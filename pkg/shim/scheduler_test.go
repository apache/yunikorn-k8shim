/*
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.
*/

package shim

import (
	ctx "context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
	"gotest.tools/v3/assert"
	v1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	apis "k8s.io/apimachinery/pkg/apis/meta/v1"
	apiruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	cgotesting "k8s.io/client-go/testing"
	k8sEvents "k8s.io/client-go/tools/events"
	"k8s.io/component-helpers/storage/volume"

	"github.com/apache/yunikorn-core/pkg/scheduler/objects"
	"github.com/apache/yunikorn-k8shim/pkg/cache"
	"github.com/apache/yunikorn-k8shim/pkg/client"
	"github.com/apache/yunikorn-k8shim/pkg/common"
	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
	"github.com/apache/yunikorn-k8shim/pkg/common/events"
	"github.com/apache/yunikorn-k8shim/pkg/common/test"
	"github.com/apache/yunikorn-k8shim/pkg/common/utils"
	schedulerconf "github.com/apache/yunikorn-k8shim/pkg/conf"
	"github.com/apache/yunikorn-k8shim/pkg/log"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/api"
	siCommon "github.com/apache/yunikorn-scheduler-interface/lib/go/common"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

const configData = `
partitions:
  - name: default
    queues:
      - name: root
        submitacl: "*"
        queues:
          - name: a
            resources:
              guaranteed:
                memory: 100000000
                vcore: 10
              max:
                memory: 150000000
                vcore: 20
`

func TestApplicationScheduling(t *testing.T) {
	// init and register scheduler
	cluster := MockScheduler{}
	cluster.init()
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()

	err := cluster.updateConfig(configData, nil)
	assert.NilError(t, err, "update config failed")
	nodeLabels := map[string]string{
		"label1": "key1",
		"label2": "key2",
	}

	// register nodes
	err = cluster.addNode("test.host.01", nodeLabels, 100000000, 10, 10)
	assert.NilError(t, err, "add node failed")
	err = cluster.addNode("test.host.02", nodeLabels, 100000000, 10, 10)
	assert.NilError(t, err, "add node failed")

	// create app and tasks
	taskResource := common.NewResourceBuilder().
		AddResource(siCommon.Memory, 10000000).
		AddResource(siCommon.CPU, 1).
		Build()

	task1 := createTestPod("root.a", "app0001", "task0001", taskResource)
	task2 := createTestPod("root.a", "app0001", "task0002", taskResource)

	cluster.AddPod(task1)
	cluster.AddPod(task2)

	// wait for scheduling app and tasks
	// verify app state
	cluster.waitAndAssertApplicationState(t, "app0001", cache.ApplicationStates().Running)
	cluster.waitAndAssertTaskState(t, "app0001", "task0001", cache.TaskStates().Bound)
	cluster.waitAndAssertTaskState(t, "app0001", "task0002", cache.TaskStates().Bound)

	// complete pods
	task1Upd := task1.DeepCopy()
	task1Upd.Status.Phase = v1.PodSucceeded
	cluster.UpdatePod(task1, task1Upd)
	cluster.waitAndAssertTaskState(t, "app0001", "task0001", cache.TaskStates().Completed)
	cluster.waitAndAssertApplicationState(t, "app0001", cache.ApplicationStates().Running)
	task2Upd := task2.DeepCopy()
	task2Upd.Status.Phase = v1.PodSucceeded
	cluster.UpdatePod(task2, task2Upd)
	cluster.waitAndAssertTaskState(t, "app0001", "task0002", cache.TaskStates().Completed)
	err = cluster.waitForApplicationStateInCore("app0001", partitionName, "Completing")
	assert.NilError(t, err)
	app := cluster.getApplicationFromCore("app0001", partitionName)
	assert.Equal(t, 0, len(app.GetAllRequests()), "asks were not removed from the application")
	assert.Equal(t, 0, len(app.GetAllAllocations()), "allocations were not removed from the application")
}

func TestRejectApplications(t *testing.T) {
	// init and register scheduler
	cluster := MockScheduler{}
	cluster.init()
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()

	err := cluster.updateConfig(configData, nil)
	assert.NilError(t, err, "update config failed")

	nodeLabels := map[string]string{
		"label1": "key1",
		"label2": "key2",
	}

	// register nodes
	err = cluster.addNode("test.host.01", nodeLabels, 100000000, 10, 10)
	assert.NilError(t, err)
	err = cluster.addNode("test.host.02", nodeLabels, 100000000, 10, 10)
	assert.NilError(t, err)

	// create app and tasks
	appID := "app0001"
	taskResource := common.NewResourceBuilder().
		AddResource(siCommon.Memory, 10000000).
		AddResource(siCommon.CPU, 1).
		Build()

	task1 := createTestPod("root.non_exist_queue", appID, "task0001", taskResource)
	cluster.AddPod(task1)

	// wait for scheduling app and tasks
	// verify app state
	cluster.waitAndAssertApplicationState(t, appID, cache.ApplicationStates().Failed)

	// make the task terminal state
	cluster.DeletePod(task1)
	cluster.waitAndAssertTaskState(t, "app0001", "task0001", cache.TaskStates().Completed)
	// make sure the shim side has clean up the failed app
	cluster.waitForApplicationDeletion(t, appID)

	// submit again
	task1 = createTestPod("root.a", appID, "task0001", taskResource)
	cluster.AddPod(task1)

	cluster.waitAndAssertApplicationState(t, appID, cache.ApplicationStates().Running)
	cluster.waitAndAssertTaskState(t, appID, "task0001", cache.TaskStates().Bound)
}

// The replacement pod arrives before the next scheduling cycle removes the Failed application.
func TestRejectedApplicationReplacementPod(t *testing.T) {
	cluster := MockScheduler{}
	cluster.init()
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()

	err := cluster.updateConfig(configData, nil)
	assert.NilError(t, err, "update config failed")
	err = cluster.addNode("test.host.01", map[string]string{}, 100000000, 10, 10)
	assert.NilError(t, err)

	appID := "app0001"
	taskResource := common.NewResourceBuilder().
		AddResource(siCommon.Memory, 10000000).
		AddResource(siCommon.CPU, 1).
		Build()
	rejected := createTestPod("root.non_exist_queue", appID, "task0001", taskResource)
	cluster.AddPod(rejected)
	cluster.waitAndAssertApplicationState(t, appID, cache.ApplicationStates().Failed)

	failed := rejected.DeepCopy()
	failed.Status.Phase = v1.PodFailed
	cluster.UpdatePod(rejected, failed)
	cluster.AddPod(createTestPod("root.a", appID, "task0002", taskResource))

	cluster.waitAndAssertApplicationState(t, appID, cache.ApplicationStates().Running)
	cluster.waitAndAssertTaskState(t, appID, "task0002", cache.TaskStates().Bound)
}

func TestSchedulerRegistrationFailed(t *testing.T) {
	var callback api.ResourceManagerCallback

	mockedAPIProvider := client.NewMockedAPIProvider(false)
	mockedAPIProvider.GetAPIs().SchedulerAPI = test.NewSchedulerAPIMock().RegisterFunction(
		func(request *si.RegisterResourceManagerRequest,
			callback api.ResourceManagerCallback) (*si.RegisterResourceManagerResponse, error) {
			return nil, fmt.Errorf("some error")
		})

	ctx := cache.NewContext(mockedAPIProvider)
	shim := newShimSchedulerInternal(ctx, mockedAPIProvider, callback, func() {})
	assert.Error(t, shim.Run(), "some error")
	assertStopChannelClosed(t, shim)

	// Stop must remain safe when Run() already stopped the shim after its failure.
	shim.Stop()
}

func TestSchedulerStopClosesStopChannel(t *testing.T) {
	mockedAPIProvider := client.NewMockedAPIProvider(false)
	shim := newShimSchedulerInternal(cache.NewContext(mockedAPIProvider), mockedAPIProvider, nil, func() {})

	shim.Stop()
	assertStopChannelClosed(t, shim)

	// Stop must be idempotent because callers can invoke it after a failed Run().
	shim.Stop()
}

func TestSchedulerStopStopsAPIFactory(t *testing.T) {
	mockedAPIProvider := client.NewMockedAPIProvider(false)
	apiProvider := &trackingAPIProvider{APIProvider: mockedAPIProvider}
	shim := newShimSchedulerInternal(cache.NewContext(apiProvider), apiProvider, nil, func() {})

	shim.Stop()
	assert.Check(t, apiProvider.stopped.Load(), "API provider should be stopped with the scheduler")

	shim.Stop()
}

func TestSchedulingLoopsShutdownOnStop(t *testing.T) {
	cluster := MockScheduler{}
	cluster.init()
	assert.NilError(t, cluster.start(), "failed to start cluster")
	assert.Check(t, cluster.started.Load(), "cluster should be started")

	// Ensure both scheduling loops are active
	err := utils.WaitForCondition(func() bool {
		return utils.CountGoroutines("(*KubernetesShim).doScheduling") == 2
	}, 10*time.Millisecond, 5*time.Second)
	assert.NilError(t, err, "both scheduling loops should be running after cluster start")

	// Verify stop terminates both scheduling loops
	cluster.stop()
	err = utils.WaitForCondition(func() bool {
		return utils.CountGoroutines("(*KubernetesShim).doScheduling") == 0
	}, 10*time.Millisecond, 5*time.Second)
	assert.NilError(t, err, "both scheduling loops should terminate when scheduler is stopped")
}

func TestNewCallbackWithCancel(t *testing.T) {
	mockedAPIProvider := client.NewMockedAPIProvider(false)
	shimCtx := cache.NewContext(mockedAPIProvider)

	callback, cancel := newCallbackWithCancel(shimCtx)
	assert.Assert(t, callback != nil, "expected a non-nil callback")
	assert.Assert(t, cancel != nil, "expected a non-nil cancel func")
	cancel() // must be safe to invoke
}

func TestSchedulerNilCancelCallbacksFallsBackToNoop(t *testing.T) {
	mockedAPIProvider := client.NewMockedAPIProvider(false)
	shim := newShimSchedulerInternal(cache.NewContext(mockedAPIProvider), mockedAPIProvider, nil, nil)

	assert.Assert(t, shim.cancelCallbacks != nil, "nil cancelCallbacks must fall back to a no-op")
	shim.cancelCallbacks() // must not panic
	shim.Stop()            // Stop() invokes cancelCallbacks(); must not panic either
}
func assertStopChannelClosed(t *testing.T, shim *KubernetesShim) {
	t.Helper()
	select {
	case <-shim.stopChan:
	default:
		t.Fatal("scheduler stop channel should be closed")
	}
}

type trackingAPIProvider struct {
	client.APIProvider
	stopped atomic.Bool
}

func (p *trackingAPIProvider) Stop() {
	p.stopped.Store(true)
	p.APIProvider.Stop()
}

func TestTaskFailures(t *testing.T) {
	// init and register scheduler
	cluster := MockScheduler{}
	cluster.init()
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()

	// mock a transient pod bind failure: task0001 fails its first two bind attempts and
	// then succeeds. With the bind retry mechanism the task must recover and bind rather
	// than failing.
	var task1BindAttempts atomic.Int32
	cluster.apiProvider.MockBindFn(func(pod *v1.Pod, hostID string) error {
		if pod.Name == "task0001" && task1BindAttempts.Add(1) <= 2 {
			return fmt.Errorf("mocked transient error when binding the pod")
		}
		return nil
	})

	err := cluster.updateConfig(configData, nil)
	assert.NilError(t, err, "update config failed")

	nodeLabels := map[string]string{
		"label1": "key1",
		"label2": "key2",
	}
	// register nodes
	err = cluster.addNode("test.host.01", nodeLabels, 100000000, 10, 10)
	assert.NilError(t, err, "add node failed")
	err = cluster.addNode("test.host.02", nodeLabels, 100000000, 10, 10)
	assert.NilError(t, err, "add node failed")

	// create app and tasks
	taskResource := common.NewResourceBuilder().
		AddResource(siCommon.Memory, 50000000).
		AddResource(siCommon.CPU, 5).
		Build()
	task1 := createTestPod("root.a", "app0001", "task0001", taskResource)
	task2 := createTestPod("root.a", "app0001", "task0002", taskResource)
	cluster.AddPod(task1)
	cluster.AddPod(task2)

	// wait for scheduling app and tasks
	// both tasks must end up bound: task0002 directly, task0001 after its bind is retried
	cluster.waitAndAssertApplicationState(t, "app0001", cache.ApplicationStates().Running)
	cluster.waitAndAssertTaskState(t, "app0001", "task0001", cache.TaskStates().Bound)
	cluster.waitAndAssertTaskState(t, "app0001", "task0002", cache.TaskStates().Bound)

	// both tasks get bound, so we are expecting 2 allocations in the scheduler
	err = cluster.waitAndVerifySchedulerAllocations("root.a",
		"[mycluster]default", "app0001", 2)
	assert.NilError(t, err, "number of allocations is not expected, error")
	assert.Assert(t, task1BindAttempts.Load() >= 3, "task0001 bind should have been retried before succeeding")
}

func TestForeignPodTracking(t *testing.T) {
	cluster := MockScheduler{}
	cluster.init()
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()

	err := cluster.updateConfig(configData, nil)
	assert.NilError(t, err, "update config failed")
	addNode(&cluster, "node-1")

	podResource := common.NewResourceBuilder().
		AddResource(siCommon.Memory, 1000).
		AddResource(siCommon.CPU, 1).
		Build()
	pod1 := createTestPod("root.a", "", "foreign-1", podResource)
	pod1.Spec.SchedulerName = ""
	pod1.Spec.NodeName = "node-1"
	pod2 := createTestPod("root.a", "", "foreign-2", podResource)
	pod2.Spec.SchedulerName = ""
	pod2.Spec.NodeName = "node-1"

	cluster.AddPod(pod1)
	cluster.AddPod(pod2)

	err = cluster.waitAndAssertForeignAllocationInCore(partitionName, "foreign-1", "node-1", true)
	assert.NilError(t, err)
	err = cluster.waitAndAssertForeignAllocationInCore(partitionName, "foreign-2", "node-1", true)
	assert.NilError(t, err)

	// update pod resources
	pod1Copy := pod1.DeepCopy()
	pod1Copy.Spec.Containers[0].Resources.Requests[siCommon.Memory] = *resource.NewQuantity(500, resource.DecimalSI)
	pod1Copy.Spec.Containers[0].Resources.Requests[siCommon.CPU] = *resource.NewMilliQuantity(2000, resource.DecimalSI)

	cluster.UpdatePod(pod1, pod1Copy)
	expectedUsage := common.NewResourceBuilder().
		AddResource(siCommon.Memory, 500).
		AddResource(siCommon.CPU, 2).
		AddResource("pods", 1).
		Build()
	err = cluster.waitAndAssertForeignAllocationResources(partitionName, "foreign-1", "node-1", expectedUsage)
	assert.NilError(t, err)

	// delete pods
	cluster.DeletePod(pod1)
	cluster.DeletePod(pod2)

	err = cluster.waitAndAssertForeignAllocationInCore(partitionName, "foreign-1", "node-1", false)
	assert.NilError(t, err)
	err = cluster.waitAndAssertForeignAllocationInCore(partitionName, "foreign-2", "node-1", false)
	assert.NilError(t, err)
}

func newForeignTestPod(name, nodeName string, memGiga, cpuMilli int64, priority int32, allowPreemption string) *v1.Pod {
	var annotations map[string]string
	if allowPreemption != "" {
		annotations = map[string]string{constants.AnnotationAllowPreemption: allowPreemption}
	}
	return &v1.Pod{
		TypeMeta: apis.TypeMeta{Kind: "Pod", APIVersion: "v1"},
		ObjectMeta: apis.ObjectMeta{
			Name:        name,
			Namespace:   "default",
			UID:         types.UID(name),
			Annotations: annotations,
		},
		Spec: v1.PodSpec{
			SchedulerName: v1.DefaultSchedulerName,
			NodeName:      nodeName,
			Priority:      &priority,
			Containers: []v1.Container{
				{
					Name: "c1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							v1.ResourceMemory: *resource.NewScaledQuantity(memGiga, resource.Giga),
							v1.ResourceCPU:    *resource.NewMilliQuantity(cpuMilli, resource.DecimalSI),
						},
					},
				},
			},
		},
		Status: v1.PodStatus{Phase: v1.PodRunning},
	}
}

func TestForeignPodPreemption_RegularPreemption(t *testing.T) {
	const preemptionConfig = `
partitions:
  - name: default
    queues:
      - name: root
        submitacl: "*"
        queues:
          - name: guaranteed
            properties:
              preemption.delay: 100ms
            resources:
              guaranteed:
                memory: 12G
                vcore: 12000
              max:
                memory: 16G
                vcore: 16000
`
	cluster := MockScheduler{}
	cluster.init()
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()

	assert.NilError(t, cluster.updateConfig(preemptionConfig, nil), "update config failed")
	addNode(&cluster, "node-1") // 16G memory, 16000m CPU

	var deletedForeignPod atomic.Pointer[v1.Pod]
	cluster.apiProvider.MockDeleteFn(func(pod *v1.Pod) error {
		deletedForeignPod.Store(pod)
		go cluster.DeletePod(pod)
		return nil
	})

	foreignPod := newForeignTestPod("foreign-victim-1", "node-1", 12, 12000, 10, "")
	cluster.AddPod(foreignPod)
	assert.NilError(t, cluster.waitAndAssertForeignAllocationInCore(partitionName, "foreign-victim-1", "node-1", true))

	highPrio := int32(100)
	ykPod := &v1.Pod{
		TypeMeta: apis.TypeMeta{Kind: "Pod", APIVersion: "v1"},
		ObjectMeta: apis.ObjectMeta{
			Name:      "yk-preemptor-1",
			Namespace: "default",
			UID:       types.UID("yk-preemptor-1"),
			Labels: map[string]string{
				constants.LabelApplicationID: "app-preemptor-1",
				constants.LabelQueueName:     "root.guaranteed",
			},
		},
		Spec: v1.PodSpec{
			SchedulerName: constants.SchedulerName,
			Priority:      &highPrio,
			Containers: []v1.Container{
				{
					Name: "c1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							v1.ResourceMemory: *resource.NewScaledQuantity(8, resource.Giga),
							v1.ResourceCPU:    *resource.NewMilliQuantity(8000, resource.DecimalSI),
						},
					},
				},
			},
		},
		Status: v1.PodStatus{Phase: v1.PodPending},
	}
	cluster.AddPod(ykPod)

	err := utils.WaitForCondition(func() bool {
		return deletedForeignPod.Load() != nil
	}, 50*time.Millisecond, 10*time.Second)
	assert.NilError(t, err, "foreign victim pod was not deleted by shim")
	assert.Equal(t, "foreign-victim-1", deletedForeignPod.Load().Name)
	assert.NilError(t, cluster.waitAndAssertForeignAllocationInCore(partitionName, "foreign-victim-1", "node-1", false))

	cluster.waitAndAssertApplicationState(t, "app-preemptor-1", cache.ApplicationStates().Running)
	cluster.waitAndAssertTaskState(t, "app-preemptor-1", "yk-preemptor-1", cache.TaskStates().Bound)
}

func TestForeignPodPreemption_RequiredNodePreemption(t *testing.T) {
	const dsConfig = `
partitions:
  - name: default
    queues:
      - name: root
        submitacl: "*"
        queues:
          - name: system
            resources:
              max:
                memory: 20G
                vcore: 20000
`
	cluster := MockScheduler{}
	cluster.init()
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()

	assert.NilError(t, cluster.updateConfig(dsConfig, nil), "update config failed")
	addNode(&cluster, "node-1") // 16G memory, 16000m CPU

	var deletedCount atomic.Int32
	var deletedPod atomic.Pointer[v1.Pod]
	cluster.apiProvider.MockDeleteFn(func(pod *v1.Pod) error {
		deletedCount.Add(1)
		deletedPod.Store(pod)
		go cluster.DeletePod(pod)
		return nil
	})

	ykControlPlane := newForeignTestPod("yunikorn-scheduler", "node-1", 2, 2000, 0, "")
	ykControlPlane.Namespace = schedulerconf.GetSchedulerConf().Namespace
	ykControlPlane.Labels = map[string]string{constants.LabelApp: constants.YunikornPod}
	optedOutForeign := newForeignTestPod("foreign-opted-out", "node-1", 6, 6000, 10, constants.False)
	preemptableForeign := newForeignTestPod("foreign-preemptable", "node-1", 6, 6000, 10, "")
	cluster.AddPod(ykControlPlane)
	cluster.AddPod(optedOutForeign)
	cluster.AddPod(preemptableForeign)
	assert.NilError(t, cluster.waitAndAssertForeignAllocationInCore(partitionName, "yunikorn-scheduler", "node-1", true))
	assert.NilError(t, cluster.waitAndAssertForeignAllocationInCore(partitionName, "foreign-opted-out", "node-1", true))
	assert.NilError(t, cluster.waitAndAssertForeignAllocationInCore(partitionName, "foreign-preemptable", "node-1", true))

	highPrio := int32(1000)
	dsPod := &v1.Pod{
		TypeMeta: apis.TypeMeta{Kind: "Pod", APIVersion: "v1"},
		ObjectMeta: apis.ObjectMeta{
			Name:      "yk-daemonset-1",
			Namespace: "default",
			UID:       types.UID("yk-daemonset-1"),
			Labels: map[string]string{
				constants.LabelApplicationID: "app-ds-1",
				constants.LabelQueueName:     "root.system",
			},
			OwnerReferences: []apis.OwnerReference{
				{APIVersion: "apps/v1", Kind: constants.DaemonSetType, Name: "ds-test", UID: "ds-uid-1"},
			},
		},
		Spec: v1.PodSpec{
			SchedulerName: constants.SchedulerName,
			Priority:      &highPrio,
			Affinity: &v1.Affinity{
				NodeAffinity: &v1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
						NodeSelectorTerms: []v1.NodeSelectorTerm{
							{
								MatchFields: []v1.NodeSelectorRequirement{
									{Key: "metadata.name", Operator: v1.NodeSelectorOpIn, Values: []string{"node-1"}},
								},
							},
						},
					},
				},
			},
			Containers: []v1.Container{
				{
					Name: "c1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							v1.ResourceMemory: *resource.NewScaledQuantity(6, resource.Giga),
							v1.ResourceCPU:    *resource.NewMilliQuantity(6000, resource.DecimalSI),
						},
					},
				},
			},
		},
		Status: v1.PodStatus{Phase: v1.PodPending},
	}
	cluster.AddPod(dsPod)

	cluster.waitAndAssertApplicationState(t, "app-ds-1", cache.ApplicationStates().Running)
	cluster.waitAndAssertTaskState(t, "app-ds-1", "yk-daemonset-1", cache.TaskStates().Bound)
	assert.Equal(t, int32(1), deletedCount.Load(), "only one foreign pod should be deleted")
	assert.Assert(t, deletedPod.Load() != nil)
	assert.Equal(t, "foreign-preemptable", deletedPod.Load().Name)
	assert.NilError(t, cluster.waitAndAssertForeignAllocationInCore(partitionName, "foreign-preemptable", "node-1", false))
	assert.NilError(t, cluster.waitAndAssertForeignAllocationInCore(partitionName, "foreign-opted-out", "node-1", true))
	assert.NilError(t, cluster.waitAndAssertForeignAllocationInCore(partitionName, "yunikorn-scheduler", "node-1", true))
}

func TestForeignPodPreemption_YuniKornPodSkippedByCore(t *testing.T) {
	const preemptionConfig = `
partitions:
  - name: default
    queues:
      - name: root
        submitacl: "*"
        queues:
          - name: guaranteed
            properties:
              preemption.delay: 100ms
            resources:
              guaranteed:
                memory: 12G
                vcore: 12000
              max:
                memory: 32G
                vcore: 32000
`
	cluster := MockScheduler{}
	cluster.init()
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()

	assert.NilError(t, cluster.updateConfig(preemptionConfig, nil), "update config failed")
	addNode(&cluster, "node-1") // 16G memory, 16000m CPU
	addNode(&cluster, "node-2") // 16G memory, 16000m CPU

	var deletedPods atomic.Int32
	var deletedPod atomic.Pointer[v1.Pod]
	cluster.apiProvider.MockDeleteFn(func(pod *v1.Pod) error {
		deletedPods.Add(1)
		deletedPod.Store(pod)
		go cluster.DeletePod(pod)
		return nil
	})

	// node-1 is occupied solely by a YuniKorn control-plane pod (priority 0).
	// Without AllocTypeNonPreemptable filtering in core, core would pick node-1's YuniKorn pod
	// over node-2's opted-out foreign pod (priority 10), fail to delete it in the shim, and stall preemption.
	ykControlPlane := newForeignTestPod("yunikorn-scheduler", "node-1", 12, 12000, 0, "")
	ykControlPlane.Namespace = schedulerconf.GetSchedulerConf().Namespace
	ykControlPlane.Labels = map[string]string{constants.LabelApp: constants.YunikornPod}
	cluster.AddPod(ykControlPlane)
	assert.NilError(t, cluster.waitAndAssertForeignAllocationInCore(partitionName, "yunikorn-scheduler", "node-1", true))

	coreNode1 := cluster.coreContext.Scheduler.GetClusterContext().GetNode("node-1", partitionName)
	assert.Assert(t, coreNode1 != nil)
	ykCoreAlloc := coreNode1.GetAllocation("yunikorn-scheduler")
	assert.Assert(t, ykCoreAlloc != nil)
	assert.Assert(t, !ykCoreAlloc.IsPreemptable(), "YuniKorn control-plane allocation must be marked non-preemptable in core")
	assert.Equal(t, siCommon.AllocTypeNonPreemptable, ykCoreAlloc.GetTag(siCommon.Foreign))

	// node-2 is occupied by a regular foreign pod that soft-opted out via annotation
	optedOutForeign := newForeignTestPod("foreign-opted-out", "node-2", 12, 12000, 10, constants.False)
	cluster.AddPod(optedOutForeign)
	assert.NilError(t, cluster.waitAndAssertForeignAllocationInCore(partitionName, "foreign-opted-out", "node-2", true))

	highPrio := int32(100)
	ykWorkload := &v1.Pod{
		TypeMeta: apis.TypeMeta{Kind: "Pod", APIVersion: "v1"},
		ObjectMeta: apis.ObjectMeta{
			Name:      "yk-preemptor-workload",
			Namespace: "default",
			UID:       types.UID("yk-preemptor-workload"),
			Labels: map[string]string{
				constants.LabelApplicationID: "app-preemptor-yk",
				constants.LabelQueueName:     "root.guaranteed",
			},
		},
		Spec: v1.PodSpec{
			SchedulerName: constants.SchedulerName,
			Priority:      &highPrio,
			Containers: []v1.Container{
				{
					Name: "c1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							v1.ResourceMemory: *resource.NewScaledQuantity(8, resource.Giga),
							v1.ResourceCPU:    *resource.NewMilliQuantity(8000, resource.DecimalSI),
						},
					},
				},
			},
		},
		Status: v1.PodStatus{Phase: v1.PodPending},
	}
	cluster.AddPod(ykWorkload)

	err := utils.WaitForCondition(func() bool {
		return deletedPod.Load() != nil
	}, 50*time.Millisecond, 10*time.Second)
	assert.NilError(t, err, "expected foreign-opted-out on node-2 to be preempted")
	assert.Equal(t, int32(1), deletedPods.Load())
	assert.Equal(t, "foreign-opted-out", deletedPod.Load().Name)
	assert.Assert(t, !ykCoreAlloc.IsPreempted(), "YuniKorn control-plane allocation must never be marked preempted in core")
	assert.NilError(t, cluster.waitAndAssertForeignAllocationInCore(partitionName, "yunikorn-scheduler", "node-1", true))
	assert.NilError(t, cluster.waitAndAssertForeignAllocationInCore(partitionName, "foreign-opted-out", "node-2", false))

	cluster.waitAndAssertApplicationState(t, "app-preemptor-yk", cache.ApplicationStates().Running)
	cluster.waitAndAssertTaskState(t, "app-preemptor-yk", "yk-preemptor-workload", cache.TaskStates().Bound)
}

func TestSchedulingGates(t *testing.T) {
	cluster := MockScheduler{}
	cluster.init()
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()

	err := cluster.updateConfig(configData, nil)
	assert.NilError(t, err, "update config failed")
	addNode(&cluster, "node-1")

	podResource := common.NewResourceBuilder().
		AddResource(siCommon.Memory, 50000000).
		AddResource(siCommon.CPU, 5).
		Build()
	pod1 := createTestPod("root.a", "app0001", "task0001", podResource)
	pod1.Spec.SchedulingGates = []v1.PodSchedulingGate{{Name: "gate"}}

	cluster.AddPod(pod1)
	time.Sleep(time.Second)
	app := cluster.context.GetApplication("app0001")
	assert.Assert(t, app == nil, "application should not exist in the shim")
	coreApp := cluster.getApplicationFromCore("app0001", partitionName)
	assert.Assert(t, coreApp == nil, "application should not exist in the core")

	pod1Upd := pod1.DeepCopy()
	pod1Upd.Spec.SchedulingGates = nil
	cluster.UpdatePod(pod1, pod1Upd)
	err = cluster.waitForApplicationStateInCore("app0001", partitionName, "Running")
	assert.NilError(t, err, "application has not transitioned to Running state")
}

func TestAllocationRestoredOnNodeRegistration(t *testing.T) {
	testCases := []struct {
		name      string
		completed bool
	}{
		{"Completing", false},
		{"Completed", true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cluster := MockScheduler{}
			cluster.init()
			assert.NilError(t, cluster.start(), "failed to start cluster")
			defer cluster.stop()

			err := cluster.updateConfig(configData, nil)
			assert.NilError(t, err, "update config failed")
			node := addNode(&cluster, "node-1")

			podResource := common.NewResourceBuilder().
				AddResource(siCommon.Memory, 1000).
				AddResource(siCommon.CPU, 1).
				Build()
			pod1 := createTestPod("root.a", "app0001", "task0001", podResource)
			cluster.AddPod(pod1)
			cluster.waitAndAssertApplicationState(t, "app0001", cache.ApplicationStates().Running)
			cluster.waitAndAssertTaskState(t, "app0001", "task0001", cache.TaskStates().Bound)
			err = cluster.waitAndVerifySchedulerAllocations("root.a", partitionName, "app0001", 1)
			assert.NilError(t, err, "pod was not allocated")

			// the bind is mocked, update the pod to bound and running on the node
			pod1Running := pod1.DeepCopy()
			pod1Running.Spec.NodeName = "node-1"
			pod1Running.Status.Phase = v1.PodRunning
			cluster.UpdatePod(pod1, pod1Running)

			if tc.completed {
				// the core completes an application without allocations after the completing timeout
				objects.SetCompletingTimeout(100 * time.Millisecond)
				defer objects.SetCompletingTimeout(30 * time.Second)
			}
			// removing the node removes the allocation from the core, the pod keeps running on the node
			cluster.DeleteNode(node)
			if tc.completed {
				// the node stays away until the core has completed the application
				err = cluster.waitForCompletedApplicationInCore("app0001", partitionName)
				assert.NilError(t, err, "application was not completed in the core")
			} else {
				err = cluster.waitAndVerifySchedulerAllocations("root.a", partitionName, "app0001", 0)
				assert.NilError(t, err, "allocation was not removed with the node")
			}

			// the node registers again and adopts the running pod
			cluster.AddNode(node)
			err = cluster.waitAndVerifySchedulerAllocations("root.a", partitionName, "app0001", 1)
			assert.NilError(t, err, "allocation was not restored when the node registered again")
			coreNode := cluster.coreContext.Scheduler.GetClusterContext().GetNode("node-1", partitionName)
			assert.Assert(t, coreNode != nil, "node is not registered in the core")
			// the core adds the allocation to the application before the node
			err = utils.WaitForCondition(func() bool {
				return coreNode.GetAllocation("task0001") != nil
			}, 10*time.Millisecond, 5*time.Second)
			assert.NilError(t, err, "allocation is not restored on the node")
			err = cluster.waitForApplicationStateInCore("app0001", partitionName, "Running")
			assert.NilError(t, err, "application is not running in the core")
			cluster.waitAndAssertTaskState(t, "app0001", "task0001", cache.TaskStates().Bound)
		})
	}
}

func TestDaemonSetPodWithBoundPVC(t *testing.T) {
	pvc, pv := boundPVC("data")
	cluster := MockScheduler{}
	cluster.initWithObjects(t, pvc, pv)
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()
	assert.NilError(t, cluster.updateConfig(configData, nil), "update config failed")
	addNode(&cluster, "node-1")

	cluster.AddPod(asDaemonSetPod(podWithPVC("app0001", "task0001", "data"), "node-1"))

	cluster.waitAndAssertApplicationState(t, "app0001", cache.ApplicationStates().Running)
	cluster.waitAndAssertTaskState(t, "app0001", "task0001", cache.TaskStates().Bound)
	assertRequiredNodeAllocation(t, &cluster, "node-1")
}

func TestGangMemberWithBoundPVC(t *testing.T) {
	pvc, pv := boundPVC("data")
	cluster := MockScheduler{}
	cluster.initWithObjects(t, pvc, pv)
	mockPlaceholderPods(&cluster)
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()
	assert.NilError(t, cluster.updateConfig(configData, nil), "update config failed")
	addNode(&cluster, "node-1")

	cluster.AddPod(asGangMember(podWithPVC("app0001", "task0001", "data")))

	cluster.waitAndAssertApplicationState(t, "app0001", cache.ApplicationStates().Running)
	cluster.waitAndAssertTaskState(t, "app0001", "task0001", cache.TaskStates().Bound)
	assertOneReplacedPlaceholder(t, &cluster)
}

func TestDaemonSetPodWithClaim(t *testing.T) {
	cluster := MockScheduler{}
	clientSet := cluster.initWithObjects(t, deviceClaim("gpu", "node-1")...)
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()
	assert.NilError(t, cluster.updateConfig(configData, nil), "update config failed")
	addNode(&cluster, "node-1")

	cluster.AddPod(asDaemonSetPod(podWithClaim("app0001", "task0001", "gpu"), "node-1"))

	cluster.waitAndAssertApplicationState(t, "app0001", cache.ApplicationStates().Running)
	cluster.waitAndAssertTaskState(t, "app0001", "task0001", cache.TaskStates().Bound)
	assertRequiredNodeAllocation(t, &cluster, "node-1")
	assertClaimAllocated(t, clientSet, "gpu")
}

func TestGangMemberWithClaim(t *testing.T) {
	cluster := MockScheduler{}
	clientSet := cluster.initWithObjects(t, deviceClaim("gpu", "node-1")...)
	mockPlaceholderPods(&cluster)
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()
	assert.NilError(t, cluster.updateConfig(configData, nil), "update config failed")
	addNode(&cluster, "node-1")

	cluster.AddPod(asGangMember(podWithClaim("app0001", "task0001", "gpu")))

	cluster.waitAndAssertApplicationState(t, "app0001", cache.ApplicationStates().Running)
	cluster.waitAndAssertTaskState(t, "app0001", "task0001", cache.TaskStates().Bound)
	assertOneReplacedPlaceholder(t, &cluster)
	assertClaimAllocated(t, clientSet, "gpu")
}

// TestGangMemberWithClaimOnOtherNode runs a member that cannot use its placeholder's node, so the core picks node-2
// with the full predicates. Another pod takes the only device there before the placeholder is released.
func TestGangMemberWithClaimOnOtherNode(t *testing.T) {
	cluster := MockScheduler{}
	clientSet := cluster.initWithObjects(t, append(deviceClaim("gpu", "node-2"), deviceClaim("gpu2", "node-2")[2])...)
	released := make(chan struct{})
	release := make(chan struct{})
	mockPlaceholderPods(&cluster)
	cluster.apiProvider.MockDeleteFn(func(pod *v1.Pod) error {
		released <- struct{}{}
		go func() {
			<-release
			cluster.apiProvider.DeletePod(pod)
		}()
		return nil
	})
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()
	assert.NilError(t, cluster.updateConfig(configData, nil), "update config failed")
	addNode(&cluster, "node-1")
	member := asGangMember(podWithClaim("app0001", "task0001", "gpu"))
	member.Spec.NodeSelector = map[string]string{"gpu": "yes"}
	cluster.AddPod(member)
	// the placeholders are on node-1
	cluster.waitAndAssertApplicationState(t, "app0001", cache.ApplicationStates().Running)
	node := addNode(&cluster, "node-2")
	labelled := node.DeepCopy()
	labelled.Labels = map[string]string{"gpu": "yes"}
	cluster.UpdateNode(node, labelled)
	select {
	case <-released:
	case <-time.After(10 * time.Second):
		t.Fatal("no placeholder was released for the member")
	}

	cluster.AddPod(podWithClaim("app0002", "task0002", "gpu2"))
	cluster.waitAndAssertApplicationState(t, "app0002", cache.ApplicationStates().Running)
	cluster.waitAndAssertTaskState(t, "app0002", "task0002", cache.TaskStates().Bound)
	close(release)

	rolledBack := false
	assert.NilError(t, utils.WaitForCondition(func() bool {
		for len(recorder.Events) > 0 {
			rolledBack = strings.Contains(<-recorder.Events, "PodDRABindFailure") || rolledBack
		}
		return rolledBack || cluster.context.GetApplication("app0001").GetTask("task0001").GetTaskState() == cache.TaskStates().Bound
	}, 10*time.Millisecond, 10*time.Second), "the member was neither rolled back nor bound")
	assertClaimAllocated(t, clientSet, "gpu2")
	claim, err := clientSet.ResourceV1().ResourceClaims("default").Get(ctx.Background(), "gpu", apis.GetOptions{})
	assert.NilError(t, err)
	assert.Assert(t, claim.Status.Allocation == nil, "the member got a device that is in use: %v", claim.Status.Allocation)
	assert.Assert(t, rolledBack, "the member was bound")
}

func TestPodWithUnboundPVC(t *testing.T) {
	pod := podWithPVC("app0001", "task0001", "data")
	cluster := MockScheduler{}
	clientSet := cluster.initWithObjects(t, append(unboundPVC("data"), pod.DeepCopy(), &v1.Node{Name: "node-1", ResourceVersion: "1"})...)
	bindClaimsOnClaimRef(clientSet)
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()
	assert.NilError(t, cluster.updateConfig(configData, nil), "update config failed")
	addNode(&cluster, "node-1")

	cluster.AddPod(pod)

	cluster.waitAndAssertApplicationState(t, "app0001", cache.ApplicationStates().Running)
	cluster.waitAndAssertTaskState(t, "app0001", "task0001", cache.TaskStates().Bound)
	assertClaimVolume(t, clientSet, "data", "pv-data")
}

func TestDaemonSetPodWithUnboundPVC(t *testing.T) {
	pod := asDaemonSetPod(podWithPVC("app0001", "task0001", "data"), "node-1")
	cluster := MockScheduler{}
	clientSet := cluster.initWithObjects(t, append(unboundPVC("data"), pod.DeepCopy(), &v1.Node{Name: "node-1", ResourceVersion: "1"})...)
	bindClaimsOnClaimRef(clientSet)
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()
	assert.NilError(t, cluster.updateConfig(configData, nil), "update config failed")
	addNode(&cluster, "node-1")

	cluster.AddPod(pod)

	cluster.waitAndAssertApplicationState(t, "app0001", cache.ApplicationStates().Running)
	cluster.waitAndAssertTaskState(t, "app0001", "task0001", cache.TaskStates().Bound)
	assertRequiredNodeAllocation(t, &cluster, "node-1")
	assertClaimVolume(t, clientSet, "data", "pv-data")
}

func TestPodWithClaimAndUnboundPVC(t *testing.T) {
	pod := podWithPVC("app0001", "task0001", "data")
	pod.Spec.ResourceClaims = podWithClaim("app0001", "task0001", "gpu").Spec.ResourceClaims
	objs := append(unboundPVC("data"), deviceClaim("gpu", "node-1")...)
	cluster := MockScheduler{}
	clientSet := cluster.initWithObjects(t, append(objs, pod.DeepCopy(), &v1.Node{Name: "node-1", ResourceVersion: "1"})...)
	bindClaimsOnClaimRef(clientSet)
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()
	assert.NilError(t, cluster.updateConfig(configData, nil), "update config failed")
	addNode(&cluster, "node-1")

	cluster.AddPod(pod)

	cluster.waitAndAssertApplicationState(t, "app0001", cache.ApplicationStates().Running)
	cluster.waitAndAssertTaskState(t, "app0001", "task0001", cache.TaskStates().Bound)
	assertClaimVolume(t, clientSet, "data", "pv-data")
	assertClaimAllocated(t, clientSet, "gpu")
}

func TestTwoPodsWithOnePV(t *testing.T) {
	first := podWithPVC("app0001", "task0001", "data-1")
	second := podWithPVC("app0002", "task0002", "data-2")
	// both claims match the PV of data-1
	objs := append(unboundPVC("data-1"), unboundPVC("data-2")[1], first.DeepCopy(), second.DeepCopy(), &v1.Node{Name: "node-1", ResourceVersion: "1"})
	cluster := MockScheduler{}
	clientSet := cluster.initWithObjects(t, objs...)
	var claimRefs atomic.Int32
	clientSet.PrependReactor("update", "persistentvolumes", func(action cgotesting.Action) (bool, apiruntime.Object, error) {
		if update, ok := action.(cgotesting.UpdateAction); ok {
			if pv, ok := update.GetObject().(*v1.PersistentVolume); ok && pv.Spec.ClaimRef != nil {
				claimRefs.Add(1)
			}
		}
		return false, nil, nil
	})
	bindClaimsOnClaimRef(clientSet)
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()
	assert.NilError(t, cluster.updateConfig(configData, nil), "update config failed")
	addNode(&cluster, "node-1")

	cluster.AddPod(first)
	cluster.AddPod(second)

	err := utils.WaitForCondition(func() bool {
		return podBound(&cluster, "app0001", "task0001") || podBound(&cluster, "app0002", "task0002")
	}, 10*time.Millisecond, 10*time.Second)
	assert.NilError(t, err, "no pod was bound")
	otherApp, otherTask := "app0002", "task0002"
	if !podBound(&cluster, "app0001", "task0001") {
		otherApp, otherTask = "app0001", "task0001"
	}
	// the other pod sees the PV assumed for the first one, so the core finds no volume for it
	err = utils.WaitForCondition(func() bool {
		app := cluster.getApplicationFromCore(otherApp, partitionName)
		if app == nil {
			return false
		}
		ask := app.GetAllocationAsk(otherTask)
		return ask != nil && slices.ContainsFunc(ask.GetAllocationLog(), func(entry *objects.AllocationLogEntry) bool {
			return strings.Contains(entry.Message, "persistent volumes")
		})
	}, 10*time.Millisecond, 5*time.Second)
	assert.NilError(t, err, "the core did not reject the other pod for the volume")
	assert.Assert(t, !podBound(&cluster, otherApp, otherTask), "both pods were bound")
	assert.Equal(t, claimRefs.Load(), int32(1), "the PV should get one claim reference")
	// the Filter has to stop the other pod, not a failed Reserve
	for len(recorder.Events) > 0 {
		event := <-recorder.Events
		assert.Assert(t, !strings.Contains(event, "PodVolumesBindFailure"), "a volume bind failed: %s", event)
	}
}

func TestPodWithUnboundPVCBindTimeout(t *testing.T) {
	originalConf := schedulerconf.GetSchedulerConf()
	defer schedulerconf.SetSchedulerConf(originalConf)
	newConf := originalConf.Clone()
	newConf.VolumeBindTimeout = time.Second
	schedulerconf.SetSchedulerConf(newConf)

	// no PV controller binds the claim, so PreBind gives up after the timeout
	pod := podWithPVC("app0001", "task0001", "data")
	cluster := MockScheduler{}
	clientSet := cluster.initWithObjects(t, append(unboundPVC("data"), pod.DeepCopy(), &v1.Node{Name: "node-1", ResourceVersion: "1"})...)
	var claimRefTime atomic.Int64
	clientSet.PrependReactor("update", "persistentvolumes", func(action cgotesting.Action) (bool, apiruntime.Object, error) {
		if update, ok := action.(cgotesting.UpdateAction); ok {
			if pv, ok := update.GetObject().(*v1.PersistentVolume); ok && pv.Spec.ClaimRef != nil {
				claimRefTime.CompareAndSwap(0, time.Now().UnixNano())
			}
		}
		return false, nil, nil
	})
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()
	assert.NilError(t, cluster.updateConfig(configData, nil), "update config failed")
	addNode(&cluster, "node-1")

	cluster.AddPod(pod)

	err := utils.WaitForCondition(func() bool {
		for {
			select {
			case event := <-recorder.Events:
				if strings.Contains(event, "PodVolumesBindFailure") {
					return true
				}
			default:
				return false
			}
		}
	}, 10*time.Millisecond, 10*time.Second)
	assert.NilError(t, err, "PreBind did not time out")
	assert.Assert(t, claimRefTime.Load() != 0, "PreBind did not set the claim reference on the PV")
	waited := time.Since(time.Unix(0, claimRefTime.Load()))
	assert.Assert(t, waited >= 900*time.Millisecond, "PreBind gave up after %v, before the timeout", waited)
}

func TestPodWithUnboundPVCBindFailure(t *testing.T) {
	pod := podWithPVC("app0001", "task0001", "data")
	cluster := MockScheduler{}
	clientSet := cluster.initWithObjects(t, append(unboundPVC("data"), pod.DeepCopy(), &v1.Node{Name: "node-1", ResourceVersion: "1"})...)
	bindClaimsOnClaimRef(clientSet)
	// rejects the first two writes of the claim reference, before the reactor that binds the claim runs
	var lock sync.Mutex
	var attempts []time.Time
	clientSet.PrependReactor("update", "persistentvolumes", func(cgotesting.Action) (bool, apiruntime.Object, error) {
		lock.Lock()
		defer lock.Unlock()
		attempts = append(attempts, time.Now())
		if len(attempts) <= 2 {
			return true, nil, errors.New("rejected by the test")
		}
		return false, nil, nil
	})
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()
	assert.NilError(t, cluster.updateConfig(configData, nil), "update config failed")
	addNode(&cluster, "node-1")

	cluster.AddPod(pod)

	cluster.waitAndAssertApplicationState(t, "app0001", cache.ApplicationStates().Running)
	cluster.waitAndAssertTaskState(t, "app0001", "task0001", cache.TaskStates().Bound)
	assertClaimVolume(t, clientSet, "data", "pv-data")
	lock.Lock()
	defer lock.Unlock()
	assert.Equal(t, len(attempts), 3)
	for i, wait := range []time.Duration{time.Second, 2 * time.Second} {
		waited := attempts[i+1].Sub(attempts[i])
		assert.Assert(t, waited >= wait, "attempt %d came after %v, expected at least %v", i+2, waited, wait)
	}
}

func TestPodDeletedWhileVolumeBindFails(t *testing.T) {
	pod := podWithPVC("app0001", "task0001", "data")
	cluster := MockScheduler{}
	clientSet := cluster.initWithObjects(t, append(unboundPVC("data"), pod.DeepCopy(), &v1.Node{Name: "node-1", ResourceVersion: "1"})...)
	var attempts atomic.Int32
	clientSet.PrependReactor("update", "persistentvolumes", func(cgotesting.Action) (bool, apiruntime.Object, error) {
		attempts.Add(1)
		return true, nil, errors.New("rejected by the test")
	})
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()
	assert.NilError(t, cluster.updateConfig(configData, nil), "update config failed")
	addNode(&cluster, "node-1")
	cluster.AddPod(pod)
	err := utils.WaitForCondition(func() bool { return attempts.Load() == 1 }, 10*time.Millisecond, 10*time.Second)
	assert.NilError(t, err, "PreBind did not write the claim reference")

	cluster.DeletePod(pod)

	// past the wait before the rollback, which a deleted pod does not need
	time.Sleep(2 * time.Second)
	for len(recorder.Events) > 0 {
		event := <-recorder.Events
		assert.Assert(t, !strings.Contains(event, "PodVolumesBindFailure"), "the deleted pod was rolled back: %s", event)
	}
	assert.Equal(t, attempts.Load(), int32(1))
}

func TestDaemonSetPodWithUnreachablePV(t *testing.T) {
	// the pod requires node-1, but the PV of its bound claim can only be used on node-2
	pod := asDaemonSetPod(podWithPVC("app0001", "task0001", "data"), "node-1")
	pvc, pv := boundPVC("data")
	pv.Spec.NodeAffinity = &v1.VolumeNodeAffinity{Required: &v1.NodeSelector{NodeSelectorTerms: []v1.NodeSelectorTerm{{
		MatchExpressions: []v1.NodeSelectorRequirement{{Key: "kubernetes.io/hostname", Operator: v1.NodeSelectorOpIn, Values: []string{"node-2"}}},
	}}}}
	cluster := MockScheduler{}
	cluster.initWithObjects(t, pvc, pv, pod.DeepCopy(), &v1.Node{Name: "node-1", ResourceVersion: "1"})
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()
	assert.NilError(t, cluster.updateConfig(configData, nil), "update config failed")
	addNode(&cluster, "node-1")
	var rollbacks []time.Time
	rolledBack := func() bool {
		for len(recorder.Events) > 0 {
			if strings.Contains(<-recorder.Events, "PodVolumesBindFailure") {
				rollbacks = append(rollbacks, time.Now())
			}
		}
		return len(rollbacks) >= 2
	}

	cluster.AddPod(pod)

	assert.NilError(t, utils.WaitForCondition(rolledBack, 10*time.Millisecond, 30*time.Second), "the pod was not rolled back twice")
	waited := rollbacks[1].Sub(rollbacks[0])
	assert.Assert(t, waited >= 1900*time.Millisecond, "the second rollback came after %v, expected about 2s", waited)
	// the third Reserve has failed by now, and its rollback waits 4s
	time.Sleep(500 * time.Millisecond)
	cluster.DeletePod(pod)
	time.Sleep(5 * time.Second)
	rollbacks = nil
	rolledBack()
	assert.Equal(t, len(rollbacks), 0, "the deleted pod was rolled back")
}

func createTestPod(queue string, appID string, taskID string, taskResource *si.Resource) *v1.Pod {
	containers := make([]v1.Container, 0)
	c1Resources := make(map[v1.ResourceName]resource.Quantity)
	for k, v := range taskResource.Resources {
		if k == siCommon.CPU {
			c1Resources[v1.ResourceName(k)] = *resource.NewMilliQuantity(v.Value, resource.DecimalSI)
		} else {
			c1Resources[v1.ResourceName(k)] = *resource.NewQuantity(v.Value, resource.DecimalSI)
		}
	}
	containers = append(containers, v1.Container{
		Name: "container-01",
		Resources: v1.ResourceRequirements{
			Requests: c1Resources,
		},
	})
	return &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name:      taskID,
			Namespace: "default",
			UID:       types.UID(taskID),
			Labels: map[string]string{
				constants.LabelApplicationID: appID,
				constants.LabelQueueName:     queue,
			},
		},
		Spec: v1.PodSpec{
			SchedulerName: constants.SchedulerName,
			Containers:    containers,
		},
		Status: v1.PodStatus{
			Phase: v1.PodPending,
		},
	}
}

// boundPVC returns a PVC that is bound to a PV without node affinity, and that PV.
func boundPVC(name string) (*v1.PersistentVolumeClaim, *v1.PersistentVolume) {
	size := v1.ResourceList{v1.ResourceStorage: resource.MustParse("1Gi")}
	modes := []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce}
	pvc := &v1.PersistentVolumeClaim{
		Name:        name,
		Namespace:   "default",
		UID:         types.UID("uid-" + name),
		Annotations: map[string]string{volume.AnnBindCompleted: "yes"},
		Spec: v1.PersistentVolumeClaimSpec{
			AccessModes: modes,
			Resources:   v1.VolumeResourceRequirements{Requests: size},
			VolumeName:  "pv-" + name,
		},
		Status: v1.PersistentVolumeClaimStatus{Phase: v1.ClaimBound},
	}
	pv := &v1.PersistentVolume{
		Name: "pv-" + name,
		Spec: v1.PersistentVolumeSpec{
			Capacity:               size,
			AccessModes:            modes,
			ClaimRef:               &v1.ObjectReference{Namespace: pvc.Namespace, Name: pvc.Name, UID: pvc.UID},
			PersistentVolumeSource: v1.PersistentVolumeSource{NFS: &v1.NFSVolumeSource{Server: "nfs", Path: "/" + name}},
		},
		Status: v1.PersistentVolumeStatus{Phase: v1.VolumeBound},
	}
	return pvc, pv
}

func podWithPVC(appID, taskID, pvcName string) *v1.Pod {
	res := common.NewResourceBuilder().AddResource(siCommon.Memory, 10000000).AddResource(siCommon.CPU, 1).Build()
	pod := createTestPod("root.a", appID, taskID, res)
	pod.Spec.Volumes = []v1.Volume{{
		Name:         "data",
		VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: pvcName}},
	}}
	return pod
}

// asDaemonSetPod makes pod a DaemonSet pod that requires node.
func asDaemonSetPod(pod *v1.Pod, node string) *v1.Pod {
	pod.OwnerReferences = []apis.OwnerReference{{APIVersion: "apps/v1", Kind: constants.DaemonSetType, Name: "ds", UID: "ds-uid"}}
	pod.Spec.Affinity = &v1.Affinity{NodeAffinity: &v1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{NodeSelectorTerms: []v1.NodeSelectorTerm{{
			MatchFields: []v1.NodeSelectorRequirement{{Key: "metadata.name", Operator: v1.NodeSelectorOpIn, Values: []string{node}}},
		}}},
	}}
	return pod
}

func assertRequiredNodeAllocation(t *testing.T, cluster *MockScheduler, node string) {
	t.Helper()
	allocs := cluster.getApplicationFromCore("app0001", partitionName).GetAllAllocations()
	assert.Equal(t, len(allocs), 1)
	assert.Equal(t, allocs[0].GetRequiredNode(), node, "pod was not allocated as a required node pod")
}

// mockPlaceholderPods makes the placeholders that the shim creates and deletes come back through the informer.
func mockPlaceholderPods(cluster *MockScheduler) {
	cluster.apiProvider.MockCreateFn(func(pod *v1.Pod) (*v1.Pod, error) {
		pod.UID = types.UID("uid-" + pod.Name)
		go cluster.apiProvider.AddPod(pod)
		return pod, nil
	})
	cluster.apiProvider.MockDeleteFn(func(pod *v1.Pod) error {
		go cluster.apiProvider.DeletePod(pod)
		return nil
	})
}

// asGangMember makes pod the only member of a gang with two placeholders.
func asGangMember(pod *v1.Pod) *v1.Pod {
	// with a zero creation time the placeholder timeout has passed, and no placeholders are created
	pod.CreationTimestamp = apis.Now()
	pod.Annotations = map[string]string{
		constants.AnnotationTaskGroupName: "group",
		constants.AnnotationTaskGroups:    `[{"name":"group","minMember":2,"minResource":{"cpu":"1","memory":"10M"}}]`,
	}
	return pod
}

// assertOneReplacedPlaceholder checks that the pod replaced a placeholder at the first try: a failed replacement
// still uses up a placeholder, and the pod is then bound once all are used up.
func assertOneReplacedPlaceholder(t *testing.T, cluster *MockScheduler) {
	t.Helper()
	app := cluster.getApplicationFromCore("app0001", partitionName)
	err := utils.WaitForCondition(func() bool {
		phData := app.GetAllPlaceholderData()
		return len(phData) == 1 && phData[0].Replaced == 1
	}, 10*time.Millisecond, 5*time.Second)
	assert.NilError(t, err, "expected one replaced placeholder")
}

// unboundPVC returns a WaitForFirstConsumer PVC, its storage class, and an available PV that matches it.
func unboundPVC(name string) []apiruntime.Object {
	size := v1.ResourceList{v1.ResourceStorage: resource.MustParse("1Gi")}
	modes := []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce}
	waitForFirstConsumer := storagev1.VolumeBindingWaitForFirstConsumer
	return []apiruntime.Object{
		&storagev1.StorageClass{Name: "local", ResourceVersion: "1", Provisioner: "kubernetes.io/no-provisioner", VolumeBindingMode: &waitForFirstConsumer},
		&v1.PersistentVolumeClaim{
			Name:            name,
			Namespace:       "default",
			UID:             types.UID("uid-" + name),
			ResourceVersion: "1",
			Spec: v1.PersistentVolumeClaimSpec{
				AccessModes:      modes,
				Resources:        v1.VolumeResourceRequirements{Requests: size},
				StorageClassName: new("local"),
			},
			Status: v1.PersistentVolumeClaimStatus{Phase: v1.ClaimPending},
		},
		&v1.PersistentVolume{
			Name:            "pv-" + name,
			ResourceVersion: "1",
			Spec: v1.PersistentVolumeSpec{
				Capacity:               size,
				AccessModes:            modes,
				StorageClassName:       "local",
				PersistentVolumeSource: v1.PersistentVolumeSource{NFS: &v1.NFSVolumeSource{Server: "nfs", Path: "/" + name}},
			},
			Status: v1.PersistentVolumeStatus{Phase: v1.VolumeAvailable},
		},
	}
}

// bindClaimsOnClaimRef binds a claim to its PV, as the PV controller does, once the scheduler sets the claim reference.
func bindClaimsOnClaimRef(clientSet *fake.Clientset) {
	clientSet.PrependReactor("update", "persistentvolumes", func(action cgotesting.Action) (bool, apiruntime.Object, error) {
		if update, ok := action.(cgotesting.UpdateAction); ok {
			if pv, ok := update.GetObject().(*v1.PersistentVolume); ok && pv.Spec.ClaimRef != nil {
				go bindClaim(clientSet, pv.Spec.ClaimRef.Name, pv.Name)
			}
		}
		return false, nil, nil
	})
}

func bindClaim(clientSet *fake.Clientset, claim, volumeName string) {
	pvc, err := clientSet.CoreV1().PersistentVolumeClaims("default").Get(ctx.Background(), claim, apis.GetOptions{})
	if err == nil {
		pvc.Spec.VolumeName = volumeName
		pvc.Annotations = map[string]string{volume.AnnBindCompleted: "yes"}
		pvc.Status.Phase = v1.ClaimBound
		_, err = clientSet.CoreV1().PersistentVolumeClaims("default").Update(ctx.Background(), pvc, apis.UpdateOptions{})
	}
	if err != nil {
		log.Log(log.Test).Error("unable to bind the claim", zap.String("claim", claim), zap.Error(err))
	}
}

func assertClaimVolume(t *testing.T, clientSet *fake.Clientset, claim, volumeName string) {
	t.Helper()
	pvc, err := clientSet.CoreV1().PersistentVolumeClaims("default").Get(t.Context(), claim, apis.GetOptions{})
	assert.NilError(t, err)
	assert.Equal(t, pvc.Spec.VolumeName, volumeName, "claim was not bound to the PV")
}

func podBound(cluster *MockScheduler, appID, taskID string) bool {
	app := cluster.context.GetApplication(appID)
	if app == nil {
		return false
	}
	task := app.GetTask(taskID)
	return task != nil && task.GetTaskState() == cache.TaskStates().Bound
}

// deviceClaim returns a ResourceClaim for one device, its device class, and a ResourceSlice with one device on node.
func deviceClaim(name, node string) []apiruntime.Object {
	return []apiruntime.Object{
		&resourcev1.DeviceClass{
			Name:            "gpu",
			ResourceVersion: "1",
			Spec:            resourcev1.DeviceClassSpec{Selectors: []resourcev1.DeviceSelector{{CEL: &resourcev1.CELDeviceSelector{Expression: `device.driver == "gpu.example.com"`}}}},
		},
		&resourcev1.ResourceSlice{
			Name:            node + "-gpu",
			ResourceVersion: "1",
			Spec: resourcev1.ResourceSliceSpec{
				Driver:   "gpu.example.com",
				Pool:     resourcev1.ResourcePool{Name: node, ResourceSliceCount: 1},
				NodeName: new(node),
				Devices:  []resourcev1.Device{{Name: "gpu-0"}},
			},
		},
		&resourcev1.ResourceClaim{
			Name:            name,
			Namespace:       "default",
			UID:             types.UID("uid-" + name),
			ResourceVersion: "1",
			Spec: resourcev1.ResourceClaimSpec{Devices: resourcev1.DeviceClaim{Requests: []resourcev1.DeviceRequest{{
				Name:    "gpu",
				Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: "gpu", AllocationMode: resourcev1.DeviceAllocationModeExactCount, Count: 1},
			}}}},
		},
	}
}

func podWithClaim(appID, taskID, claimName string) *v1.Pod {
	res := common.NewResourceBuilder().AddResource(siCommon.Memory, 10000000).AddResource(siCommon.CPU, 1).Build()
	pod := createTestPod("root.a", appID, taskID, res)
	pod.Spec.ResourceClaims = []v1.PodResourceClaim{{Name: "gpu", ResourceClaimName: new(claimName)}}
	return pod
}

func assertClaimAllocated(t *testing.T, clientSet *fake.Clientset, name string) {
	t.Helper()
	claim, err := clientSet.ResourceV1().ResourceClaims("default").Get(t.Context(), name, apis.GetOptions{})
	assert.NilError(t, err)
	assert.Assert(t, claim.Status.Allocation != nil, "claim has no allocation")
}
