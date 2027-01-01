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
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gotest.tools/v3/assert"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	apis "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/apache/yunikorn-core/pkg/scheduler/objects"
	"github.com/apache/yunikorn-k8shim/pkg/cache"
	"github.com/apache/yunikorn-k8shim/pkg/client"
	"github.com/apache/yunikorn-k8shim/pkg/common"
	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
	"github.com/apache/yunikorn-k8shim/pkg/common/test"
	"github.com/apache/yunikorn-k8shim/pkg/common/utils"
	schedulerconf "github.com/apache/yunikorn-k8shim/pkg/conf"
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

// simulate PVC error during Context.AssumePod() call
func TestAssumePodError(t *testing.T) {
	cluster := MockScheduler{}
	cluster.init()
	binder := test.NewVolumeBinderMock()
	binder.EnableVolumeClaimsError("unable to get volume claims")
	cluster.apiProvider.SetVolumeBinder(binder)
	assert.NilError(t, cluster.start(), "failed to start cluster")
	defer cluster.stop()

	err := cluster.updateConfig(configData, nil)
	assert.NilError(t, err, "update config failed")
	addNode(&cluster, "node-1")

	// create app and task which will fail due to simulated volume error
	taskResource := common.NewResourceBuilder().
		AddResource(siCommon.Memory, 1000).
		AddResource(siCommon.CPU, 1).
		Build()
	pod1 := createTestPod("root.a", "app0001", "task0001", taskResource)
	cluster.AddPod(pod1)

	// wait for core to deliver the first allocation to the shim; the allocationKey is
	// set in the callback before the AssumePod retry loop starts, so it becomes
	// visible immediately — well before the long exponential backoff runs to completion.
	err = utils.WaitForCondition(func() bool {
		shimApp := cluster.context.GetApplication("app0001")
		if shimApp == nil {
			return false
		}
		task := shimApp.GetTask("task0001")
		return task != nil && task.GetAllocationKey() != ""
	}, time.Second, 30*time.Second)
	assert.NilError(t, err, "task allocation key was never set; core did not allocate the ask")

	// with the rollback-on-AssumePod-failure implementation the task must NOT fail;
	// instead, each failed AssumePod attempt rolls the allocation back to a pending
	// ask in core so the scheduler can retry on a different node.
	shimApp := cluster.context.GetApplication("app0001")
	assert.Assert(t, shimApp != nil, "application should still be present in the shim")
	task := shimApp.GetTask("task0001")
	assert.Assert(t, task != nil, "task should still be present in the shim")
	assert.Check(t, task.GetTaskState() == cache.TaskStates().Scheduling,
		"task must be in Scheduling state while AssumePod retries are in flight")
	assert.Equal(t, 0, len(cluster.GetBoundPods(false)),
		"no pods should be bound when AssumePod always fails")
}

// TestAssumePodError_AbortsOnShutdown verifies that Stop() interrupts the
// AssumePod retry loop instead of letting it run out its full 30-step,
// ~29s backoff after shutdown.
func TestAssumePodError_AbortsOnShutdown(t *testing.T) {
	cluster := MockScheduler{}
	cluster.init()
	binder := test.NewVolumeBinderMock()
	binder.EnableVolumeClaimsError("unable to get volume claims")
	cluster.apiProvider.SetVolumeBinder(binder)
	assert.NilError(t, cluster.start(), "failed to start cluster")

	err := cluster.updateConfig(configData, nil)
	assert.NilError(t, err, "update config failed")
	addNode(&cluster, "node-1")

	taskResource := common.NewResourceBuilder().
		AddResource(siCommon.Memory, 1000).
		AddResource(siCommon.CPU, 1).
		Build()
	pod1 := createTestPod("root.a", "app0001", "task0001", taskResource)
	cluster.AddPod(pod1)

	// wait until the retry loop has made repeated attempts, proving it is
	// actively blocking the RM callback goroutine on the 1s-per-step backoff
	err = utils.WaitForCondition(func() bool {
		return binder.GetVolumeClaimsCallCount() >= 2
	}, 100*time.Millisecond, 10*time.Second)
	assert.NilError(t, err, "AssumePod retry never made repeated attempts")

	countAtStop := binder.GetVolumeClaimsCallCount()
	cluster.stop()

	// at most the single attempt already in flight when Stop() ran may still land
	err = utils.WaitForCondition(func() bool {
		return binder.GetVolumeClaimsCallCount() <= countAtStop+1
	}, 50*time.Millisecond, time.Second)
	assert.NilError(t, err, "AssumePod made more than one additional attempt after shim.Stop()")

	settledCount := binder.GetVolumeClaimsCallCount()
	// the pre-fix backoff retries roughly once per second; wait more than a
	// full step to prove the loop actually exited rather than merely being
	// mid-sleep
	time.Sleep(2 * time.Second)
	assert.Equal(t, settledCount, binder.GetVolumeClaimsCallCount(),
		"AssumePod kept retrying after shim.Stop(); the retry loop did not abort on shutdown")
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

// TestNewShimSchedulerLogsCause verifies that a failure to create the API factory says why.
func TestNewShimSchedulerLogsCause(t *testing.T) {
	// the failure exits the process, so it runs in a copy of the test binary
	if kubeconfig := os.Getenv("TEST_FATAL_KUBECONFIG"); kubeconfig != "" {
		NewShimScheduler(nil, &schedulerconf.SchedulerConf{KubeConfig: kubeconfig}, nil)
		return
	}
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	assert.NilError(t, os.WriteFile(kubeconfig, []byte(`apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: "http://127.0.0.1:1"}}]
contexts: [{name: c, context: {cluster: c, user: u}}]
current-context: c
users: [{name: u, user: {}}]
`), 0o600))
	//nolint:gosec // os.Args[0] is this test binary
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestNewShimSchedulerLogsCause$")
	// inside a pod the in-cluster config would win over the kubeconfig
	cmd.Env = append(os.Environ(), "TEST_FATAL_KUBECONFIG="+kubeconfig, "KUBERNETES_SERVICE_HOST=")
	out, err := cmd.CombinedOutput()
	assert.ErrorContains(t, err, "exit status 1")
	assert.Assert(t, strings.Contains(string(out), "failed to read the server version"), "output: %s", out)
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
