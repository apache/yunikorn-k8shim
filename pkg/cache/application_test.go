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

package cache

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp/cmpopts"
	"gotest.tools/v3/assert"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	apis "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sEvents "k8s.io/client-go/tools/events"

	"github.com/apache/yunikorn-k8shim/pkg/client"
	"github.com/apache/yunikorn-k8shim/pkg/common"
	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
	"github.com/apache/yunikorn-k8shim/pkg/common/events"
	"github.com/apache/yunikorn-k8shim/pkg/common/utils"
	"github.com/apache/yunikorn-k8shim/pkg/dispatcher"
	"github.com/apache/yunikorn-k8shim/pkg/locking"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/api"
	siCommon "github.com/apache/yunikorn-scheduler-interface/lib/go/common"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

const (
	yunikorn    = "yunikorn"
	container01 = "container-01"
	pod         = "pod-test-00001"
	kindPod     = "Pod"
	task01      = "task01"
	task02      = "task02"
	testGroup1  = "test-group-1"
	testGroup2  = "test-group-2"
	memory      = "memory"
	pod1        = "pod00001"
	Default     = "default"
	queueStr    = "queue"
	pod2        = "pod00002"
)

type recorderTime struct {
	time int64
	lock *locking.RWMutex
}

func TestNewApplication(t *testing.T) {
	tags := map[string]string{"namespace": "test"}
	app := NewApplication(appID1, "root.queue", "testuser", testGroups, tags, newMockSchedulerAPI())
	assert.Equal(t, app.GetApplicationID(), appID1)
	assert.Equal(t, app.GetApplicationState(), ApplicationStates().New)
	assert.Equal(t, app.partition, constants.DefaultPartition)
	assert.Equal(t, len(app.taskMap), 0)
	assert.Equal(t, app.GetApplicationState(), ApplicationStates().New)
	assert.Equal(t, app.queue, "root.queue")
	assert.DeepEqual(t, app.groups, []string{"dev", yunikorn})
	assert.DeepEqual(t, app.GetTags(), tags)
}

func TestSubmitApplication(t *testing.T) {
	app := NewApplication(appID1, "root.abc", "testuser", testGroups, map[string]string{}, newMockSchedulerAPI())
	err := app.handle(NewSubmitApplicationEvent(app.applicationID))
	assert.NilError(t, err)
	assertAppState(t, app, ApplicationStates().Submitted, 10*time.Second)

	// app already submitted
	err = app.handle(NewSubmitApplicationEvent(app.applicationID))
	if err == nil {
		// this should give an error
		t.Error("expecting error got 'nil'")
	}
	assertAppState(t, app, ApplicationStates().Submitted, 10*time.Second)
}

func TestRunApplication(t *testing.T) {
	ms := &mockSchedulerAPI{}
	ms.UpdateApplicationFn = func(request *si.ApplicationRequest) error {
		assert.Equal(t, len(request.New), 1)
		assert.Equal(t, request.New[0].ApplicationID, appID1)
		assert.Equal(t, request.New[0].QueueName, "root.abc")
		return nil
	}

	app := NewApplication(appID1, "root.abc", "testuser", testGroups, map[string]string{}, ms)

	// app must be submitted before being able to run
	err := app.handle(NewRunApplicationEvent(app.applicationID))
	if err == nil {
		// this should give an error
		t.Error("expecting error got 'nil'")
	}
	assertAppState(t, app, ApplicationStates().New, 3*time.Second)

	// submit the app
	err = app.handle(NewSubmitApplicationEvent(app.applicationID))
	assert.NilError(t, err)
	assertAppState(t, app, ApplicationStates().Submitted, 3*time.Second)

	// app must be accepted first
	err = app.handle(NewRunApplicationEvent(app.applicationID))
	if err == nil {
		// this should give an error
		t.Error("expecting error got 'nil'")
	}
	assertAppState(t, app, ApplicationStates().Submitted, 3*time.Second)
}

func TestFailApplication(t *testing.T) {
	context := initContextForTest()
	dispatcher.RegisterEventHandler("TestAppHandler", dispatcher.EventTypeApp, context.ApplicationEventHandler())
	dispatcher.Start()
	defer dispatcher.Stop()

	// inject the mocked clients to the placeholder manager
	createdPods := newThreadSafePodsMap()
	mockedAPIProvider := client.NewMockedAPIProvider(false)
	mockedAPIProvider.MockCreateFn(func(pod *v1.Pod) (*v1.Pod, error) {
		createdPods.add(pod)
		return pod, nil
	})
	mgr := NewPlaceholderManager(mockedAPIProvider.GetAPIs())
	mgr.Start()
	defer mgr.Stop()

	rt := &recorderTime{
		time: int64(0),
		lock: &locking.RWMutex{},
	}
	ms := &mockSchedulerAPI{}
	// set Recorder to mocked type
	mr := events.NewMockedRecorder()
	mr.OnEventf = func() {
		rt.lock.Lock()
		defer rt.lock.Unlock()
		rt.time++
	}
	events.SetRecorder(mr)
	defer events.SetRecorder(events.NewMockedRecorder())
	resources := make(map[v1.ResourceName]resource.Quantity)
	containers := make([]v1.Container, 0)
	containers = append(containers, v1.Container{
		Name: container01,
		Resources: v1.ResourceRequirements{
			Requests: resources,
		},
	})
	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: pod,
			UID:  uid1,
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	}
	app := NewApplication(appID, "root.abc", "testuser", testGroups, map[string]string{}, ms)
	task1 := NewTask(task01, app, context, pod)
	task2 := NewTask(task02, app, context, pod)
	task3 := NewTask("task03", app, context, pod)
	task4 := NewTask("task04", app, context, pod)
	// set task states to new/pending/scheduling/running
	task1.sm.SetState(TaskStates().New)
	task2.sm.SetState(TaskStates().Pending)
	task3.sm.SetState(TaskStates().Scheduling)
	task4.sm.SetState(TaskStates().Allocated)
	app.addTask(task1)
	app.addTask(task2)
	app.addTask(task3)
	app.addTask(task4)
	app.SetState(ApplicationStates().Accepted)
	errMess := "Test Error Message"
	err := app.handle(NewFailApplicationEvent(app.applicationID, errMess))
	assert.NilError(t, err)
	assertAppState(t, app, ApplicationStates().Failing, 3*time.Second)
	err = app.handle(NewFailApplicationEvent(app.applicationID, errMess))
	assert.NilError(t, err)
	assertAppState(t, app, ApplicationStates().Failed, 3*time.Second)
	assert.Equal(t, rt.time, int64(6))
	// reset time to 0
	rt.time = 0
	app2 := NewApplication(app2ID, "root.abc", "testuser", testGroups, map[string]string{}, ms)
	app2.SetState(ApplicationStates().New)
	err = app2.handle(NewFailApplicationEvent(app2.applicationID, errMess))
	if err == nil {
		t.Error("expecting error got 'nil'")
	}
	assertAppState(t, app2, ApplicationStates().New, 3*time.Second)
	app2.SetState(ApplicationStates().Submitted)
	err = app2.handle(NewFailApplicationEvent(app2.applicationID, errMess))
	assert.NilError(t, err)
	assertAppState(t, app2, ApplicationStates().Failing, 3*time.Second)
	err = app2.handle(NewFailApplicationEvent(app2.applicationID, errMess))
	assert.NilError(t, err)
	assertAppState(t, app2, ApplicationStates().Failed, 3*time.Second)
	assert.Equal(t, rt.time, int64(0))
}

func TestSetUnallocatedPodsToFailedWhenFailApplication(t *testing.T) {
	context := initContextForTest()
	dispatcher.RegisterEventHandler("TestAppHandler", dispatcher.EventTypeApp, context.ApplicationEventHandler())
	dispatcher.Start()
	defer dispatcher.Stop()

	// inject the mocked clients to the placeholder manager
	createdPods := newThreadSafePodsMap()
	mockedAPIProvider := client.NewMockedAPIProvider(false)
	mockedAPIProvider.MockCreateFn(func(pod *v1.Pod) (*v1.Pod, error) {
		createdPods.add(pod)
		return pod, nil
	})
	mgr := NewPlaceholderManager(mockedAPIProvider.GetAPIs())
	mgr.Start()
	defer mgr.Stop()

	mockClient := mockedAPIProvider.GetAPIs().KubeClient
	context.apiProvider.GetAPIs().KubeClient = mockClient

	ms := &mockSchedulerAPI{}
	// set Recorder to mocked type
	mr := events.NewMockedRecorder()
	events.SetRecorder(mr)
	defer events.SetRecorder(events.NewMockedRecorder())
	resources := make(map[v1.ResourceName]resource.Quantity)
	containers := make([]v1.Container, 0)
	containers = append(containers, v1.Container{
		Name: container01,
		Resources: v1.ResourceRequirements{
			Requests: resources,
		},
	})
	pod1, err := mockClient.Create(t.Context(), &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: pod,
			UID:  uid1,
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	})
	assert.NilError(t, err)
	pod2, err := mockClient.Create(t.Context(), &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "pod-test-00002",
			UID:  uid2,
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	})
	assert.NilError(t, err)
	pod3, err := mockClient.Create(t.Context(), &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "pod-test-00003",
			UID:  "UID-00003",
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	})
	assert.NilError(t, err)
	app := NewApplication(appID, "root.abc", "testuser", testGroups, map[string]string{}, ms)
	task1 := NewTask(task01, app, context, pod1)
	task2 := NewTaskPlaceholder(task02, app, context, pod2)
	task3 := NewTask("task03", app, context, pod3)
	task1.sm.SetState(TaskStates().Pending)
	task2.sm.SetState(TaskStates().Scheduling)
	task3.sm.SetState(TaskStates().Scheduling)
	app.addTask(task1)
	app.addTask(task2)
	app.addTask(task3)
	app.SetState(ApplicationStates().Accepted)
	errMess := constants.ApplicationInsufficientResourcesFailure
	err = app.handle(NewFailApplicationEvent(app.applicationID, errMess))
	assert.NilError(t, err)
	assertAppState(t, app, ApplicationStates().Failing, 3*time.Second)
	err = app.handle(NewFailApplicationEvent(app.applicationID, errMess))
	assert.NilError(t, err)
	assertAppState(t, app, ApplicationStates().Failed, 3*time.Second)

	// Note that the status of pod 2, a placeholder pod, doesn't matter because it will be cleaned up
	newPod1, err := mockClient.Get(pod1.Namespace, pod1.Name)
	assert.NilError(t, err)
	assert.Equal(t, newPod1.Status.Phase, v1.PodFailed, 3*time.Second)
	assert.Equal(t, newPod1.Status.Reason, constants.ApplicationInsufficientResourcesFailure, 3*time.Second)
	newPod3, err := mockClient.Get(pod3.Namespace, pod3.Name)
	assert.NilError(t, err)
	assert.Equal(t, newPod3.Status.Phase, v1.PodFailed, 3*time.Second)
	assert.Equal(t, newPod3.Status.Reason, constants.ApplicationInsufficientResourcesFailure, 3*time.Second)
}

func TestSetUnallocatedPodsToFailedWhenRejectApplication(t *testing.T) {
	context := initContextForTest()
	dispatcher.RegisterEventHandler("TestAppHandler", dispatcher.EventTypeApp, context.ApplicationEventHandler())
	dispatcher.Start()
	defer dispatcher.Stop()

	// inject the mocked clients to the placeholder manager
	createdPods := newThreadSafePodsMap()
	mockedAPIProvider := client.NewMockedAPIProvider(false)
	mockedAPIProvider.MockCreateFn(func(pod *v1.Pod) (*v1.Pod, error) {
		createdPods.add(pod)
		return pod, nil
	})

	mockClient := mockedAPIProvider.GetAPIs().KubeClient
	context.apiProvider.GetAPIs().KubeClient = mockClient
	mgr := NewPlaceholderManager(mockedAPIProvider.GetAPIs())
	mgr.Start()
	defer mgr.Stop()

	ms := &mockSchedulerAPI{}
	// set Recorder to mocked type
	mr := events.NewMockedRecorder()
	events.SetRecorder(mr)
	defer events.SetRecorder(events.NewMockedRecorder())
	resources := make(map[v1.ResourceName]resource.Quantity)
	containers := make([]v1.Container, 0)
	containers = append(containers, v1.Container{
		Name: container01,
		Resources: v1.ResourceRequirements{
			Requests: resources,
		},
	})
	pod1, err := mockClient.Create(t.Context(), &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: pod,
			UID:  uid1,
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	})
	assert.NilError(t, err)
	pod2, err := mockClient.Create(t.Context(), &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "pod-test-00002",
			UID:  uid2,
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	})
	assert.NilError(t, err)
	app := NewApplication(appID, "root.abc", "testuser", testGroups, map[string]string{}, ms)
	task1 := NewTask(task01, app, context, pod1)
	task2 := NewTask(task02, app, context, pod2)
	task1.sm.SetState(TaskStates().Pending)
	task2.sm.SetState(TaskStates().Pending)
	app.addTask(task1)
	app.addTask(task2)
	app.SetState(ApplicationStates().Submitted)
	context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: app.applicationID,
			QueueName:     app.queue,
			User:          app.user,
			Tags:          app.tags,
		},
	})
	errMess := "failed to place application app01: application rejected: no placement rule matched"
	err = app.handle(NewApplicationEvent(app.applicationID, RejectApplication, errMess))
	assert.NilError(t, err)
	assertAppState(t, app, ApplicationStates().Rejected, 3*time.Second)

	err = app.handle(NewFailApplicationEvent(app.applicationID,
		fmt.Sprintf("%s: %s", constants.ApplicationRejectedFailure, errMess)))
	assert.NilError(t, err)
	assertAppState(t, app, ApplicationStates().Failed, 3*time.Second)

	newPod1, err := mockClient.Get(pod1.Namespace, pod1.Name)
	assert.NilError(t, err)
	assert.Equal(t, newPod1.Status.Phase, v1.PodFailed, 3*time.Second)
	assert.Equal(t, newPod1.Status.Reason, constants.ApplicationRejectedFailure, 3*time.Second)
	assert.Equal(t, newPod1.Status.Message, errMess)
	newPod2, err := mockClient.Get(pod2.Namespace, pod2.Name)
	assert.NilError(t, err)
	assert.Equal(t, newPod2.Status.Phase, v1.PodFailed, 3*time.Second)
	assert.Equal(t, newPod2.Status.Reason, constants.ApplicationRejectedFailure, 3*time.Second)
	assert.Equal(t, newPod2.Status.Message, errMess)
}

func TestReleaseAppAllocation(t *testing.T) {
	context := initContextForTest()
	ms := &mockSchedulerAPI{}
	resources := make(map[v1.ResourceName]resource.Quantity)
	containers := make([]v1.Container, 0)
	containers = append(containers, v1.Container{
		Name: container01,
		Resources: v1.ResourceRequirements{
			Requests: resources,
		},
	})
	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: pod,
			UID:  uid1,
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	}
	app := NewApplication(appID, "root.abc", "testuser", testGroups, map[string]string{}, ms)
	task := NewTask(task01, app, context, pod)
	app.addTask(task)
	task.allocationKey = task.taskID
	// app must be running states
	err := app.handle(NewReleaseAppAllocationEvent(appID, si.TerminationType_TIMEOUT, task.taskID))
	if err == nil {
		// this should give an error
		t.Error("expecting error got 'nil'")
	}
	// set app states to running, let event can be trigger
	app.SetState(ApplicationStates().Running)
	assertAppState(t, app, ApplicationStates().Running, 3*time.Second)
	err = app.handle(NewReleaseAppAllocationEvent(appID, si.TerminationType_TIMEOUT, task.taskID))
	assert.NilError(t, err)
	// after handle release event the states of app must be running
	assertAppState(t, app, ApplicationStates().Running, 3*time.Second)
}

// During recovery the core can release an expired placeholder before it confirms its allocation, so the release can
// move the application to Running while that placeholder is still New on its node.
func TestOnRunning(t *testing.T) {
	ctx, api := initContextAndAPIProviderForTest()
	var lock sync.Mutex
	var deleted []string
	api.MockDeleteFn(func(pod *v1.Pod) error {
		lock.Lock()
		defer lock.Unlock()
		deleted = append(deleted, pod.Name)
		return nil
	})
	app := NewApplication(appID, "root.a", "user", testGroups, map[string]string{}, newMockSchedulerAPI())
	ctx.addApplicationToContext(app)
	app.addTask(NewTaskPlaceholder("ph-recovered", app, ctx, newPodHelper("ph-recovered", "default", "ph-recovered", "node-1", appID, v1.PodRunning)))
	app.addTask(NewTaskPlaceholder("ph-pending", app, ctx, newPodHelper("ph-pending", "default", "ph-pending", "", appID, v1.PodPending)))
	app.SetState(ApplicationStates().Accepted)

	assert.NilError(t, app.handle(NewReleaseAppAllocationEvent(appID, si.TerminationType_TIMEOUT, "ph-recovered")))
	assert.Equal(t, app.GetApplicationState(), ApplicationStates().Running)
	lock.Lock()
	defer lock.Unlock()
	assert.DeepEqual(t, deleted, []string{"ph-pending", "ph-recovered"})
}

func newMockSchedulerAPI() *mockSchedulerAPI {
	return &mockSchedulerAPI{
		registerFn: func(request *si.RegisterResourceManagerRequest, callback api.ResourceManagerCallback) (*si.RegisterResourceManagerResponse, error) {
			return nil, nil
		},
		UpdateAllocationFn: func(request *si.AllocationRequest) error {
			return nil
		},
		UpdateApplicationFn: func(request *si.ApplicationRequest) error {
			return nil
		},
		UpdateNodeFn: func(request *si.NodeRequest) error {
			return nil
		},
		UpdateConfigurationFn: func(request *si.UpdateConfigurationRequest) error {
			return nil
		},
	}
}

type mockSchedulerAPI struct {
	callback   api.ResourceManagerCallback //nolint:unused
	registerFn func(request *si.RegisterResourceManagerRequest,
		callback api.ResourceManagerCallback) (*si.RegisterResourceManagerResponse, error)
	UpdateAllocationFn    func(request *si.AllocationRequest) error
	UpdateApplicationFn   func(request *si.ApplicationRequest) error
	UpdateNodeFn          func(request *si.NodeRequest) error
	UpdateConfigurationFn func(request *si.UpdateConfigurationRequest) error
}

func (ms *mockSchedulerAPI) RegisterResourceManager(request *si.RegisterResourceManagerRequest,
	callback api.ResourceManagerCallback) (*si.RegisterResourceManagerResponse, error) {
	return ms.registerFn(request, callback)
}

func (ms *mockSchedulerAPI) UpdateAllocation(request *si.AllocationRequest) error {
	return ms.UpdateAllocationFn(request)
}

func (ms *mockSchedulerAPI) UpdateApplication(request *si.ApplicationRequest) error {
	return ms.UpdateApplicationFn(request)
}

func (ms *mockSchedulerAPI) UpdateNode(request *si.NodeRequest) error {
	return ms.UpdateNodeFn(request)
}

func (ms *mockSchedulerAPI) UpdateConfiguration(request *si.UpdateConfigurationRequest) error {
	return nil
}

func (ms *mockSchedulerAPI) Stop() {
}

func assertAppState(t *testing.T, app *Application, expectedState string, duration time.Duration) {
	deadline := time.Now().Add(duration)
	for {
		if app.sm.Current() == expectedState {
			return
		}

		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for app %s reach to state %s", app.applicationID, expectedState)
		}
	}
}

func TestAreAllTasksTerminated(t *testing.T) {
	context := initContextForTest()
	app := NewApplication(appID, "root.a", "testuser", testGroups, map[string]string{}, newMockSchedulerAPI())
	context.addApplicationToContext(app)
	// app doesn't have any task
	assert.Equal(t, app.AreAllTasksTerminated(), true)

	pod1 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "test-00001",
			UID:  uid1,
		},
	}
	pod2 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "test-00002",
			UID:  uid2,
		},
	}
	// set two task to non-terminated states
	taskID1 := task01
	task1 := NewTask(taskID1, app, context, pod1)
	app.taskMap[taskID1] = task1
	task1.sm.SetState(TaskStates().Pending)
	taskID2 := task02
	task2 := NewTask(taskID2, app, context, pod2)
	app.taskMap[taskID2] = task2
	task2.sm.SetState(TaskStates().Pending)
	// check the tasks both in non-terminated states
	assert.Equal(t, app.AreAllTasksTerminated(), false)

	// set two tasks to terminated states
	task1.sm.SetState(TaskStates().Rejected)
	task2.sm.SetState(TaskStates().Rejected)
	assert.Equal(t, app.AreAllTasksTerminated(), true)

	// set two tasks to one is terminated, another is non-terminated
	task1.sm.SetState(TaskStates().Rejected)
	task2.sm.SetState(TaskStates().Allocated)
	assert.Equal(t, app.AreAllTasksTerminated(), false)
}

func TestSetTaskGroupsAndSchedulingPolicy(t *testing.T) {
	app := NewApplication("app01", "root.a", "test-user", testGroups, map[string]string{}, newMockSchedulerAPI())
	assert.Equal(t, len(app.getTaskGroups()), 0)

	duration := int64(3000)
	app.setTaskGroups([]TaskGroup{
		{
			Name:      testGroup1,
			MinMember: 10,
			MinResource: map[string]resource.Quantity{
				v1.ResourceCPU.String():    resource.MustParse("500m"),
				v1.ResourceMemory.String(): resource.MustParse("500Mi"),
			},
		},
		{
			Name:      testGroup2,
			MinMember: 20,
			MinResource: map[string]resource.Quantity{
				v1.ResourceCPU.String():    resource.MustParse("1000m"),
				v1.ResourceMemory.String(): resource.MustParse("1000Mi"),
			},
			NodeSelector: map[string]string{
				"locate": "west",
			},
			Tolerations: []v1.Toleration{
				{
					Key:               "nodeType",
					Operator:          v1.TolerationOpEqual,
					Value:             "infra",
					Effect:            v1.TaintEffectNoSchedule,
					TolerationSeconds: &duration,
				},
			},
		},
	})

	assert.Assert(t, app.getTaskGroups() != nil)
	assert.Equal(t, len(app.getTaskGroups()), 2)

	// sort the slice to give us a stable order
	sort.Slice(app.getTaskGroups(), func(i, j int) bool {
		return strings.Compare(app.getTaskGroups()[i].Name, app.getTaskGroups()[j].Name) < 0
	})

	tg1 := app.getTaskGroups()[0]
	assert.Equal(t, tg1.Name, testGroup1)
	assert.Equal(t, tg1.MinMember, int32(10))
	assert.Equal(t, tg1.MinResource[v1.ResourceCPU.String()], resource.MustParse("500m"))
	assert.Equal(t, tg1.MinResource[v1.ResourceMemory.String()], resource.MustParse("500Mi"))

	tg2 := app.getTaskGroups()[1]
	assert.Equal(t, tg2.Name, testGroup2)
	assert.Equal(t, tg2.MinMember, int32(20))
	assert.Equal(t, len(tg2.Tolerations), 1)
	assert.Equal(t, tg2.Tolerations[0].Key, "nodeType")
	assert.Equal(t, tg2.Tolerations[0].Value, "infra")
	assert.Equal(t, tg2.Tolerations[0].Operator, v1.TolerationOpEqual)
	assert.Equal(t, tg2.Tolerations[0].Effect, v1.TaintEffectNoSchedule)
	assert.Equal(t, tg2.Tolerations[0].TolerationSeconds, &duration)

	// TG1: 500Mi, 10 members -> total 5000Mi
	// TG2: 1000Mi, 20 members -> total 20000Mi
	// overall usage 5000Mi + 20000Mi = 25000Mi. This will also be the queue usage so the correct handling
	// CPU is normal as it specifies milli cpu to start with
	// Pods should always be equal to the sum of the MinMember values
	expectedPlaceholderAsk := common.NewResourceBuilder().AddResource("pods", 30).AddResource(siCommon.Memory, 25000*1024*1024).AddResource(siCommon.CPU, 25000).Build()
	actualPlaceholderAsk := app.getPlaceholderAsk()
	assert.DeepEqual(t, actualPlaceholderAsk, expectedPlaceholderAsk, cmpopts.IgnoreUnexported(si.Resource{}, si.Quantity{}))
}

type threadSafePodsMap struct {
	pods map[string]*v1.Pod
	locking.RWMutex
}

func newThreadSafePodsMap() *threadSafePodsMap {
	return &threadSafePodsMap{
		pods: make(map[string]*v1.Pod),
	}
}

func (t *threadSafePodsMap) add(pod *v1.Pod) {
	t.Lock()
	defer t.Unlock()
	t.pods[pod.Name] = pod
}

func (t *threadSafePodsMap) count() int {
	t.RLock()
	defer t.RUnlock()
	return len(t.pods)
}

func TestTryReserve(t *testing.T) {
	context := initContextForTest()
	dispatcher.RegisterEventHandler("TestAppHandler", dispatcher.EventTypeApp, context.ApplicationEventHandler())
	dispatcher.Start()
	defer dispatcher.Stop()

	// inject the mocked clients to the placeholder manager
	createdPods := newThreadSafePodsMap()
	mockedAPIProvider := client.NewMockedAPIProvider(false)
	mockedAPIProvider.MockCreateFn(func(pod *v1.Pod) (*v1.Pod, error) {
		createdPods.add(pod)
		return pod, nil
	})
	mgr := NewPlaceholderManager(mockedAPIProvider.GetAPIs())
	mgr.Start()
	defer mgr.Stop()

	// create a new app
	app := NewApplication(appID1, "root.abc", "test-user",
		testGroups, map[string]string{}, mockedAPIProvider.GetAPIs().SchedulerAPI)
	context.addApplicationToContext(app)

	// set taskGroups
	app.setTaskGroups([]TaskGroup{
		{
			Name:      testGroup1,
			MinMember: 10,
			MinResource: map[string]resource.Quantity{
				v1.ResourceCPU.String():    resource.MustParse("500m"),
				v1.ResourceMemory.String(): resource.MustParse("500Mi"),
			},
		},
		{
			Name:      testGroup2,
			MinMember: 20,
			MinResource: map[string]resource.Quantity{
				v1.ResourceCPU.String():    resource.MustParse("1000m"),
				v1.ResourceMemory.String(): resource.MustParse("1000Mi"),
			},
		},
	})

	// submit the app
	assert.Assert(t, app.sm != nil)
	err := app.handle(NewSubmitApplicationEvent(app.applicationID))
	assert.NilError(t, err)
	assertAppState(t, app, ApplicationStates().Submitted, 3*time.Second)

	// accepted the app
	err = app.handle(NewSimpleApplicationEvent(app.GetApplicationID(), AcceptApplication))
	assert.NilError(t, err)

	// run app schedule
	app.Schedule()

	// since this app has taskGroups defined,
	// once the app is accepted, it is expected to see this app goes to Reserving state
	assertAppState(t, app, ApplicationStates().Reserving, 3*time.Second)

	// under Reserving state, the app will need to acquire all the placeholders it asks for
	err = utils.WaitForCondition(func() bool {
		return createdPods.count() == 30
	}, 100*time.Millisecond, 3*time.Second)
	assert.NilError(t, err, "placeholders are not created")
}

//nolint:funlen
func TestTryReservePostRestart(t *testing.T) {
	context := initContextForTest()
	dispatcher.RegisterEventHandler("TestAppHandler", dispatcher.EventTypeApp, context.ApplicationEventHandler())
	dispatcher.Start()
	defer dispatcher.Stop()

	// inject the mocked clients to the placeholder manager
	createdPods := newThreadSafePodsMap()
	mockedAPIProvider := client.NewMockedAPIProvider(false)
	mockedAPIProvider.MockCreateFn(func(pod *v1.Pod) (*v1.Pod, error) {
		createdPods.add(pod)
		return pod, nil
	})
	mgr := NewPlaceholderManager(mockedAPIProvider.GetAPIs())
	mgr.Start()
	defer mgr.Stop()

	// create a new app
	app := NewApplication(appID1, "root.abc", "test-user",
		testGroups, map[string]string{}, mockedAPIProvider.GetAPIs().SchedulerAPI)
	context.addApplicationToContext(app)

	// set taskGroups
	app.setTaskGroups([]TaskGroup{
		{
			Name:      testGroup1,
			MinMember: 10,
			MinResource: map[string]resource.Quantity{
				v1.ResourceCPU.String():    resource.MustParse("500m"),
				v1.ResourceMemory.String(): resource.MustParse("500Mi"),
			},
		},
		{
			Name:      testGroup2,
			MinMember: 20,
			MinResource: map[string]resource.Quantity{
				v1.ResourceCPU.String():    resource.MustParse("1000m"),
				v1.ResourceMemory.String(): resource.MustParse("1000Mi"),
			},
		},
	})

	// submit the app
	err := app.handle(NewSubmitApplicationEvent(app.applicationID))
	assert.NilError(t, err)
	assertAppState(t, app, ApplicationStates().Submitted, 3*time.Second)

	// accepted the app
	err = app.handle(NewSimpleApplicationEvent(app.GetApplicationID(), AcceptApplication))
	assert.NilError(t, err)

	// simulate some tasks are recovered during the restart
	// create 3 pods, 1 of them is Allocated and the other 2 are New
	resources := make(map[v1.ResourceName]resource.Quantity)
	containers := make([]v1.Container, 0)
	containers = append(containers, v1.Container{
		Name: container01,
		Resources: v1.ResourceRequirements{
			Requests: resources,
		},
	})
	task0 := NewTask("task00", app, context, &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "pod-test-00000",
			UID:  "UID-00000",
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	})
	task0.allocationKey = string(task0.pod.UID)
	task0.nodeName = "fake-host"
	task0.sm.SetState(TaskStates().Allocated)

	task1 := NewTask(task01, app, context, &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: pod,
			UID:  uid1,
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	})

	task2 := NewTask(task02, app, context, &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "pod-test-00002",
			UID:  uid2,
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	})

	// add tasks in arbitrary order (task2 before task1) to test deterministic sorting by taskID
	app.addTask(task0)
	app.addTask(task2)
	app.addTask(task1)

	// there should be 1 Allocated task, i.e task0
	// there should be 2 New tasks, i.e task1 and task2 sorted by taskID
	assert.Equal(t, len(app.getTasks(TaskStates().Allocated)), 1)
	newTasks := app.getTasks(TaskStates().New)
	assert.Equal(t, len(newTasks), 2)
	assert.Equal(t, newTasks[0].GetTaskID(), task01, "tasks with identical creation time should be sorted deterministically by taskID: expected task01 at index 0")
	assert.Equal(t, newTasks[1].GetTaskID(), task02, "tasks with identical creation time should be sorted deterministically by taskID: expected task02 at index 1")

	// run app schedule
	app.Schedule()

	// since this app has Allocated tasks, the Reserving state will be skipped
	assertAppState(t, app, ApplicationStates().Running, 3*time.Second)

	// verify there will be no placeholders created
	time.Sleep(time.Second)
	assert.Equal(t, createdPods.count(), 0)
}

func TestIsPlaceholderTimeoutElapsed(t *testing.T) {
	app := NewApplication(appID1, "root.default", "test-user",
		testGroups, map[string]string{}, newMockSchedulerAPI())
	creationTag := siCommon.DomainYuniKorn + siCommon.CreationTime

	tests := []struct {
		name    string
		timeout int64
		tag     string
		setTag  bool
		elapsed bool
	}{
		{
			name:    "no timeout configured",
			timeout: 0,
			tag:     strconv.FormatInt(time.Now().Add(-60*time.Second).Unix(), 10),
			setTag:  true,
			elapsed: false,
		},
		{
			name:    "missing creation time tag",
			timeout: 10,
			setTag:  false,
			elapsed: false,
		},
		{
			name:    "invalid creation time tag",
			timeout: 10,
			tag:     "not-a-number",
			setTag:  true,
			elapsed: false,
		},
		{
			name:    "timeout not yet elapsed",
			timeout: 60,
			tag:     strconv.FormatInt(time.Now().Unix(), 10),
			setTag:  true,
			elapsed: false,
		},
		{
			name:    "timeout elapsed",
			timeout: 10,
			tag:     strconv.FormatInt(time.Now().Add(-60*time.Second).Unix(), 10),
			setTag:  true,
			elapsed: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app.SetPlaceholderTimeout(tt.timeout)
			if tt.setTag {
				app.tags[creationTag] = tt.tag
			} else {
				delete(app.tags, creationTag)
			}
			assert.Equal(t, tt.elapsed, app.isPlaceholderTimeoutElapsed())
		})
	}
}

func TestOnReservingCreatesPlaceholdersWhenTimeoutNotElapsed(t *testing.T) {
	context := initContextForTest()
	dispatcher.RegisterEventHandler("TestAppHandler", dispatcher.EventTypeApp, context.ApplicationEventHandler())
	dispatcher.Start()
	defer dispatcher.Stop()

	createdPods := newThreadSafePodsMap()
	mockedAPIProvider := client.NewMockedAPIProvider(false)
	mockedAPIProvider.MockCreateFn(func(pod *v1.Pod) (*v1.Pod, error) {
		createdPods.add(pod)
		return pod, nil
	})
	mgr := NewPlaceholderManager(mockedAPIProvider.GetAPIs())
	mgr.Start()
	defer mgr.Stop()

	app := NewApplication(appID1, "root.abc", "test-user",
		testGroups, map[string]string{}, mockedAPIProvider.GetAPIs().SchedulerAPI)
	context.addApplicationToContext(app)
	app.setTaskGroups([]TaskGroup{
		{
			Name:      testGroup1,
			MinMember: 1,
			MinResource: map[string]resource.Quantity{
				v1.ResourceCPU.String():    resource.MustParse("500m"),
				v1.ResourceMemory.String(): resource.MustParse("500Mi"),
			},
		},
	})
	app.SetPlaceholderTimeout(300)
	app.tags[siCommon.DomainYuniKorn+siCommon.CreationTime] = strconv.FormatInt(time.Now().Unix(), 10)

	err := app.handle(NewSubmitApplicationEvent(app.applicationID))
	assert.NilError(t, err)
	err = app.handle(NewSimpleApplicationEvent(app.GetApplicationID(), AcceptApplication))
	assert.NilError(t, err)
	err = app.handle(NewSimpleApplicationEvent(app.applicationID, TryReserve))
	assert.NilError(t, err)

	assertAppState(t, app, ApplicationStates().Reserving, 3*time.Second)
	err = utils.WaitForCondition(func() bool {
		return createdPods.count() == 1
	}, 100*time.Millisecond, 3*time.Second)
	assert.NilError(t, err, "placeholders should be created when timeout has not elapsed")
}

func TestOnReservingWithExistingPlaceholders(t *testing.T) {
	context := initContextForTest()
	dispatcher.RegisterEventHandler("TestAppHandler", dispatcher.EventTypeApp, context.ApplicationEventHandler())
	dispatcher.Start()
	defer dispatcher.Stop()

	createdPods := newThreadSafePodsMap()
	mockedAPIProvider := client.NewMockedAPIProvider(false)
	mockedAPIProvider.MockCreateFn(func(pod *v1.Pod) (*v1.Pod, error) {
		createdPods.add(pod)
		return pod, nil
	})
	mgr := NewPlaceholderManager(mockedAPIProvider.GetAPIs())
	mgr.Start()
	defer mgr.Stop()

	app := NewApplication(appID1, "root.abc", "test-user",
		testGroups, map[string]string{}, mockedAPIProvider.GetAPIs().SchedulerAPI)
	context.addApplicationToContext(app)
	app.setTaskGroups([]TaskGroup{
		{
			Name:      testGroup1,
			MinMember: 2,
			MinResource: map[string]resource.Quantity{
				v1.ResourceCPU.String():    resource.MustParse("500m"),
				v1.ResourceMemory.String(): resource.MustParse("500Mi"),
			},
		},
	})
	app.SetPlaceholderTimeout(10)
	app.setSchedulingStyle(constants.SchedulingPolicyStyleParamValues["Hard"])
	app.tags[siCommon.DomainYuniKorn+siCommon.CreationTime] = strconv.FormatInt(
		time.Now().Add(-60*time.Second).Unix(), 10)

	existingPlaceholder := NewTaskPlaceholder("placeholder-01", app, context, &v1.Pod{
		ObjectMeta: apis.ObjectMeta{
			Name: "placeholder-pod-01",
			UID:  "UID-placeholder-01",
		},
	})
	existingPlaceholder.setTaskGroupName(testGroup1)
	app.addTask(existingPlaceholder)

	err := app.handle(NewSubmitApplicationEvent(app.applicationID))
	assert.NilError(t, err)
	err = app.handle(NewSimpleApplicationEvent(app.GetApplicationID(), AcceptApplication))
	assert.NilError(t, err)
	err = app.handle(NewSimpleApplicationEvent(app.applicationID, TryReserve))
	assert.NilError(t, err)

	assertAppState(t, app, ApplicationStates().Reserving, 3*time.Second)
	err = utils.WaitForCondition(func() bool {
		return createdPods.count() == 1
	}, 100*time.Millisecond, 3*time.Second)
	assert.NilError(t, err, "missing placeholders should still be created during recovery")
}

func TestOnReservingSkipsTimedOutPlaceholders(t *testing.T) {
	tests := []struct {
		name            string
		schedulingStyle string
		expectedState   string
	}{
		{
			name:            "soft",
			schedulingStyle: constants.SchedulingPolicyStyleParamDefault,
			expectedState:   ApplicationStates().Running,
		},
		{
			name:            "hard",
			schedulingStyle: constants.SchedulingPolicyStyleParamValues["Hard"],
			expectedState:   ApplicationStates().Failing,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			context := initContextForTest()
			dispatcher.RegisterEventHandler("TestAppHandler", dispatcher.EventTypeApp, context.ApplicationEventHandler())
			dispatcher.Start()
			defer dispatcher.Stop()

			createdPods := newThreadSafePodsMap()
			mockedAPIProvider := client.NewMockedAPIProvider(false)
			mockedAPIProvider.MockCreateFn(func(pod *v1.Pod) (*v1.Pod, error) {
				createdPods.add(pod)
				return pod, nil
			})
			mgr := NewPlaceholderManager(mockedAPIProvider.GetAPIs())
			mgr.Start()
			defer mgr.Stop()

			app := NewApplication(appID1, "root.abc", "test-user",
				testGroups, map[string]string{}, mockedAPIProvider.GetAPIs().SchedulerAPI)
			context.addApplicationToContext(app)
			app.setTaskGroups([]TaskGroup{
				{
					Name:      testGroup1,
					MinMember: 1,
					MinResource: map[string]resource.Quantity{
						v1.ResourceCPU.String():    resource.MustParse("500m"),
						v1.ResourceMemory.String(): resource.MustParse("500Mi"),
					},
				},
			})
			app.SetPlaceholderTimeout(1)
			app.setSchedulingStyle(tt.schedulingStyle)
			app.tags[siCommon.DomainYuniKorn+siCommon.CreationTime] = strconv.FormatInt(
				time.Now().Add(-60*time.Second).Unix(), 10)

			err := app.handle(NewSubmitApplicationEvent(app.applicationID))
			assert.NilError(t, err)
			err = app.handle(NewSimpleApplicationEvent(app.GetApplicationID(), AcceptApplication))
			assert.NilError(t, err)

			err = app.handle(NewSimpleApplicationEvent(app.applicationID, TryReserve))
			assert.NilError(t, err)

			assertAppState(t, app, tt.expectedState, 3*time.Second)
			err = utils.WaitForCondition(func() bool {
				return createdPods.count() == 0
			}, 100*time.Millisecond, time.Second)
			assert.NilError(t, err, "placeholders should not be created when timeout already elapsed")
		})
	}
}

func TestOnReservingPlaceholderCreateFailure(t *testing.T) {
	createErr := fmt.Errorf("pods %q is forbidden: %s", "tg-spark-test", "[maximum cpu usage per Pod is 7, but limit is 8, maximum memory usage per Pod is 7Gi, but limit is 8Gi]")
	tests := []struct {
		name            string
		schedulingStyle string
		expectedState   string
		expectedPhase   v1.PodPhase
		expectedReason  string
		expectedMessage string
		expectedEvent   string
	}{
		{"soft", constants.SchedulingPolicyStyleParamDefault, ApplicationStates().Running, v1.PodPending, "", "", "fall back to normal scheduling"},
		{"hard", constants.SchedulingPolicyStyleParamValues["Hard"], ApplicationStates().Failing, v1.PodFailed, constants.ApplicationPlaceholderCreateFailure, createErr.Error(), "failing application"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			context, mockedAPIProvider := initContextAndAPIProviderForTest()
			dispatcher.RegisterEventHandler("TestAppHandler", dispatcher.EventTypeApp, context.ApplicationEventHandler())
			dispatcher.Start()
			defer dispatcher.Stop()

			recorder := k8sEvents.NewFakeRecorder(1024)
			events.SetRecorder(recorder)
			defer events.SetRecorder(events.NewMockedRecorder())

			mockClient := mockedAPIProvider.GetAPIs().KubeClient
			pod, err := mockClient.Create(t.Context(), &v1.Pod{
				TypeMeta:   apis.TypeMeta{Kind: "Pod", APIVersion: "v1"},
				ObjectMeta: apis.ObjectMeta{Name: "pod-test-01", Namespace: "default", UID: "UID-01"},
				Status:     v1.PodStatus{Phase: v1.PodPending}})
			assert.NilError(t, err)
			// all placeholders are rejected, LimitRange does not allow the resources
			mockedAPIProvider.MockCreateFn(func(pod *v1.Pod) (*v1.Pod, error) {
				return nil, createErr
			})
			mgr := NewPlaceholderManager(mockedAPIProvider.GetAPIs())
			mgr.Start()
			defer mgr.Stop()

			app := NewApplication(appID, "root.abc", "test-user", testGroups, map[string]string{}, mockedAPIProvider.GetAPIs().SchedulerAPI)
			context.addApplicationToContext(app)
			app.setTaskGroups([]TaskGroup{{
				Name:        "test-group-1",
				MinMember:   2,
				MinResource: map[string]resource.Quantity{v1.ResourceCPU.String(): resource.MustParse("8"), v1.ResourceMemory.String(): resource.MustParse("8Gi")}},
			})
			app.setSchedulingStyle(tt.schedulingStyle)
			originator := NewTask("task01", app, context, pod)
			app.addTask(originator)
			app.setOriginatingTask(originator)

			err = app.handle(NewSubmitApplicationEvent(app.applicationID))
			assert.NilError(t, err)
			err = app.handle(NewSimpleApplicationEvent(app.GetApplicationID(), AcceptApplication))
			assert.NilError(t, err)
			err = app.handle(NewSimpleApplicationEvent(app.applicationID, TryReserve))
			assert.NilError(t, err)

			assertAppState(t, app, tt.expectedState, 3*time.Second)
			err = utils.WaitForCondition(func() bool {
				current, getErr := mockClient.Get(pod.Namespace, pod.Name)
				return getErr == nil && current.Status.Phase == tt.expectedPhase
			}, 10*time.Millisecond, time.Second)
			assert.NilError(t, err, "originator pod phase should be %s", tt.expectedPhase)
			updated, err := mockClient.Get(pod.Namespace, pod.Name)
			assert.NilError(t, err)
			assert.Equal(t, updated.Status.Reason, tt.expectedReason)
			assert.Equal(t, updated.Status.Message, tt.expectedMessage)

			err = utils.WaitForCondition(func() bool {
				for {
					select {
					case event := <-recorder.Events:
						if strings.Contains(event, tt.expectedEvent) && strings.Contains(event, createErr.Error()) {
							return true
						}
					default:
						return false
					}
				}
			}, 5*time.Millisecond, time.Second)
			assert.NilError(t, err, "placeholder create failure event should have been emitted")
		})
	}
}

func TestTriggerAppSubmission(t *testing.T) {
	// Trigger app submission should be successful if the app is in New state
	mockScheduler := newMockSchedulerAPI()
	var savedAppRequest *si.ApplicationRequest
	mockScheduler.UpdateApplicationFn = func(request *si.ApplicationRequest) error {
		savedAppRequest = request
		return nil
	}

	app := NewApplication(appID1, "root.abc", "test-user",
		testGroups, map[string]string{}, mockScheduler)
	app.placeholderAsk = &si.Resource{
		Resources: map[string]*si.Quantity{
			memory: {Value: 100},
		},
	}
	app.placeholderTimeoutInSec = 1
	app.tags = map[string]string{
		"testkey": "testvalue",
	}
	app.schedulingStyle = "soft"

	err := app.TriggerAppSubmission()
	assert.NilError(t, err)
	assert.Equal(t, app.GetApplicationState(), ApplicationStates().Submitted)
	assert.Assert(t, savedAppRequest != nil, "update function was not called")
	assert.Equal(t, 1, len(savedAppRequest.New))
	appRequest := savedAppRequest.New[0]
	assert.Assert(t, appRequest.PlaceholderAsk != nil, "PlaceholderAsk is not set")
	assert.Equal(t, appRequest.PlaceholderAsk.Resources[memory].Value, int64(100))
	assert.Equal(t, appID1, appRequest.ApplicationID)
	assert.Equal(t, appRequest.QueueName, "root.abc")
	assert.Equal(t, appRequest.PartitionName, Default)
	assert.Equal(t, appRequest.ExecutionTimeoutMilliSeconds, int64(1000))
	assert.Equal(t, appRequest.GangSchedulingStyle, "soft")
	assert.Assert(t, appRequest.Tags != nil, "Tags are not set")
	assert.Equal(t, appRequest.Tags["testkey"], "testvalue")
	assert.Assert(t, appRequest.Ugi != nil, "Ugi is not set")
	assert.Equal(t, appRequest.Ugi.User, "test-user")

	// Trigger app recovery should be failed if the app already leaves New state
	app = NewApplication(appID1, "root.abc", "test-user",
		testGroups, map[string]string{}, newMockSchedulerAPI())
	err = app.handle(NewSubmitApplicationEvent(app.applicationID))
	assert.NilError(t, err)
	assertAppState(t, app, ApplicationStates().Submitted, 3*time.Second)
}

func TestSkipReservationStage(t *testing.T) {
	context := initContextForTest()
	app := NewApplication(appID1, "root.queue", "test-user", testGroups, map[string]string{}, newMockSchedulerAPI())
	app.addTask(NewTask("task0001", app, context, &v1.Pod{}))
	skip := app.skipReservationStage()
	assert.Equal(t, skip, true, "expected to skip reservation because there is no task groups defined")

	// app has task groups defined, and contains 2 tasks, 1 Pending and 1 Allocated
	// expect: skip reservation
	app = NewApplication(appID1, "root.queue", "test-user", testGroups, map[string]string{}, newMockSchedulerAPI())
	task1 := NewTask("task0001", app, context, &v1.Pod{})
	task1.sm.SetState(TaskStates().New)
	task2 := NewTask("task0002", app, context, &v1.Pod{})
	task2.sm.SetState(TaskStates().Allocated)
	app.addTask(task1)
	app.addTask(task2)
	app.setTaskGroups([]TaskGroup{
		{
			Name:      testGroup1,
			MinMember: 10,
			MinResource: map[string]resource.Quantity{
				v1.ResourceCPU.String():    resource.MustParse("500m"),
				v1.ResourceMemory.String(): resource.MustParse("500Mi"),
			},
		}},
	)
	skip = app.skipReservationStage()
	assert.Equal(t, skip, true, "expected to skip reservation because there is task in Allocated state")

	// app has task groups defined, and contains 2 tasks, both are New
	// expect: do not skip reservation
	app = NewApplication(appID1, "root.queue", "test-user", testGroups, map[string]string{}, newMockSchedulerAPI())
	task1 = NewTask("task0001", app, context, &v1.Pod{})
	task1.sm.SetState(TaskStates().New)
	task2 = NewTask("task0002", app, context, &v1.Pod{})
	task2.sm.SetState(TaskStates().New)
	app.addTask(task1)
	app.addTask(task2)
	app.setTaskGroups([]TaskGroup{
		{
			Name:      testGroup1,
			MinMember: 10,
			MinResource: map[string]resource.Quantity{
				v1.ResourceCPU.String():    resource.MustParse("500m"),
				v1.ResourceMemory.String(): resource.MustParse("500Mi"),
			},
		}},
	)
	skip = app.skipReservationStage()
	assert.Equal(t, skip, false, "expected not to skip reservation")

	for _, tc := range []struct {
		name        string
		taskState   string
		placeholder bool
		wantSkip    bool
	}{
		{name: "no tasks", wantSkip: false},
		{name: "bound task", taskState: TaskStates().Bound, wantSkip: true},
		{name: "bound placeholder", taskState: TaskStates().Bound, placeholder: true, wantSkip: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := NewApplication(appID1, "root.queue", "test-user", testGroups, map[string]string{}, newMockSchedulerAPI())
			app.setTaskGroups([]TaskGroup{{Name: testGroup1, MinMember: 2}})
			if tc.taskState != "" {
				task := NewTask("task0001", app, context, &v1.Pod{})
				task.sm.SetState(tc.taskState)
				task.placeholder = tc.placeholder
				app.addTask(task)
			}
			assert.Equal(t, app.skipReservationStage(), tc.wantSkip)
		})
	}
}

func TestReleaseAppAllocationInFailingState(t *testing.T) {
	context := initContextForTest()
	// the FailApplication event at the end of this test cleans up the app placeholders,
	// which needs the package level placeholder manager; it is not started as this test
	// does not assert on the cleanup itself
	NewPlaceholderManager(context.apiProvider.GetAPIs())
	ms := &mockSchedulerAPI{}
	resources := make(map[v1.ResourceName]resource.Quantity)
	containers := make([]v1.Container, 0)
	containers = append(containers, v1.Container{
		Name: container01,
		Resources: v1.ResourceRequirements{
			Requests: resources,
		},
	})
	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: pod,
			UID:  uid1,
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	}
	app := NewApplication(appID, "root.abc", "testuser", testGroups, map[string]string{}, ms)
	task := NewTask(task01, app, context, pod)
	app.addTask(task)
	task.allocationKey = task.taskID

	// app must be running states
	err := app.handle(NewReleaseAppAllocationEvent(appID, si.TerminationType_TIMEOUT, task.taskID))
	if err == nil {
		// this should give an error
		t.Error("expecting error got 'nil'")
	}
	// set app states to running, let event can be trigger
	app.SetState(ApplicationStates().Running)
	assertAppState(t, app, ApplicationStates().Running, 3*time.Second)
	err = app.handle(NewReleaseAppAllocationEvent(appID, si.TerminationType_TIMEOUT, task.taskID))
	assert.NilError(t, err)
	// after handle release event the states of app must be running
	assertAppState(t, app, ApplicationStates().Running, 3*time.Second)
	app.SetState(ApplicationStates().Failing)
	err = app.handle(NewReleaseAppAllocationEvent(appID, si.TerminationType_TIMEOUT, task.taskID))
	assert.NilError(t, err)
	// after handle release event the states of app must be failing
	assertAppState(t, app, ApplicationStates().Failing, 3*time.Second)

	errMess := "Test Error Message"
	err = app.handle(NewFailApplicationEvent(app.applicationID, errMess))
	assert.NilError(t, err)
	// after handle fail event the states of app must be failed
	assertAppState(t, app, ApplicationStates().Failed, 3*time.Second)
}

func TestResumingStateTransitions(t *testing.T) {
	context := initContextForTest()
	dispatcher.RegisterEventHandler("TestAppHandler", dispatcher.EventTypeApp, context.ApplicationEventHandler())
	dispatcher.Start()
	defer dispatcher.Stop()

	// inject the mocked clients to the placeholder manager
	createdPods := newThreadSafePodsMap()
	mockedAPIProvider := client.NewMockedAPIProvider(false)
	mockedAPIProvider.MockCreateFn(func(pod *v1.Pod) (*v1.Pod, error) {
		createdPods.add(pod)
		return pod, nil
	})
	mgr := NewPlaceholderManager(mockedAPIProvider.GetAPIs())
	mgr.Start()
	defer mgr.Stop()

	// create a new app
	app := NewApplication(appID1, "root.abc", "test-user",
		testGroups, map[string]string{}, mockedAPIProvider.GetAPIs().SchedulerAPI)
	task1 := NewTask("task0001", app, context, &v1.Pod{})
	task1.sm.SetState(TaskStates().New)
	task2 := NewTask("task0002", app, context, &v1.Pod{})
	task2.sm.SetState(TaskStates().Allocated)

	// Add tasks
	app.addTask(task1)
	app.addTask(task2)
	task1.allocationKey = task1.taskID
	context.addApplicationToContext(app)

	// Set app state to "reserving"
	app.SetState(ApplicationStates().Reserving)

	// Fire ResumingApplicationEvent for state change from "reserving" to "resuming"
	err := app.handle(NewResumingApplicationEvent(app.applicationID))
	assert.NilError(t, err)
	assertAppState(t, app, ApplicationStates().Resuming, 3*time.Second)

	// Set 1st task status alone to "completed"
	event1 := NewSimpleTaskEvent(app.applicationID, task1.taskID, CompleteTask)
	err = task1.handle(event1)
	assert.NilError(t, err, "failed to handle CompleteTask event")
	assert.Equal(t, task1.GetTaskState(), TaskStates().Completed)

	// Still app state is "resuming"
	assertAppState(t, app, ApplicationStates().Resuming, 3*time.Second)

	// Setting 2nd task status also to "completed". Now, app state changes from "resuming" to "running"
	event2 := NewSimpleTaskEvent(app.applicationID, task2.taskID, CompleteTask)
	err = task2.handle(event2)
	assert.NilError(t, err, "failed to handle CompleteTask event")
	assert.Equal(t, task2.GetTaskState(), TaskStates().Completed)

	err = app.handle(NewSimpleApplicationEvent(app.applicationID, AppTaskCompleted))
	assert.NilError(t, err)
	assertAppState(t, app, ApplicationStates().Running, 3*time.Second)
}

func TestGetPlaceholderTasks(t *testing.T) {
	context := initContextForTest()
	app := NewApplication(appID, "root.a", "testuser", testGroups, map[string]string{}, newMockSchedulerAPI())
	task1 := NewTask("task0001", app, context, &v1.Pod{})
	task1.placeholder = true
	task2 := NewTask("task0002", app, context, &v1.Pod{})
	task2.placeholder = true
	task3 := NewTask("task0003", app, context, &v1.Pod{})

	app.addTask(task1)
	app.addTask(task2)
	app.addTask(task3)

	phTasks := app.GetPlaceHolderTasks()
	assert.Equal(t, 2, len(phTasks))
	phTasksMap := map[string]bool{
		phTasks[0].GetTaskID(): true,
		phTasks[1].GetTaskID(): true,
	}

	assert.Assert(t, phTasksMap["task0001"])
	assert.Assert(t, phTasksMap["task0002"])
}

func TestPlaceholderTimeoutEvents(t *testing.T) {
	context := initContextForTest()
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())

	pod1 := v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name:      pod1,
			Namespace: Default,
			UID:       task01,
			Labels: map[string]string{
				queueStr:        "root.a",
				"applicationId": appID1,
			},
		},
		Spec: v1.PodSpec{SchedulerName: constants.SchedulerName},
		Status: v1.PodStatus{
			Phase: v1.PodPending,
		},
	}

	// add a pending pod
	context.AddPod(&pod1)

	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name:      pod2,
			Namespace: Default,
			UID:       task02,
			Labels: map[string]string{
				queueStr:        "root.a",
				"applicationId": appID1,
			},
		},
		Spec: v1.PodSpec{SchedulerName: constants.SchedulerName},
		Status: v1.PodStatus{
			Phase: v1.PodPending,
		},
	}
	app := context.GetApplication(appID1)
	assert.Assert(t, app != nil)
	assert.Equal(t, app.GetApplicationID(), appID1)
	assert.Equal(t, app.GetApplicationState(), ApplicationStates().New)
	assert.Equal(t, app.GetQueue(), "root.a")
	assert.Equal(t, len(app.GetNewTasks()), 1)

	appID := appID1
	allocationKey := task02

	task1 := context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: appID1,
			TaskID:        task02,
			Pod:           pod,
			Placeholder:   true,
		},
	})
	assert.Assert(t, task1 != nil)
	assert.Equal(t, task1.GetTaskID(), task02)
	assert.Assert(t, app.GetTask(task02) != nil, "Task should exist")

	task1.allocationKey = allocationKey

	// set app states to running, let event can be trigger
	app.SetState(ApplicationStates().Running)
	assertAppState(t, app, ApplicationStates().Running, 3*time.Second)
	err := app.handle(NewReleaseAppAllocationEvent(appID, si.TerminationType_TIMEOUT, allocationKey))
	assert.NilError(t, err)
	// after handle release event the states of app must be running
	assertAppState(t, app, ApplicationStates().Running, 3*time.Second)

	message := "GangScheduling"
	reason := "placeholder has been timed out"
	// check that the event has been published
	err = utils.WaitForCondition(func() bool {
		for {
			select {
			case event := <-recorder.Events:
				if strings.Contains(event, reason) && strings.Contains(event, message) {
					return true
				}
			default:
				return false
			}
		}
	}, 5*time.Millisecond, 20*time.Millisecond)
	assert.NilError(t, err, "event should have been emitted")
}

func TestApplication_onReservationStateChange(t *testing.T) {
	context := initContextForTest()
	dispatcher.RegisterEventHandler("TestAppHandler", dispatcher.EventTypeApp, context.ApplicationEventHandler())
	dispatcher.Start()
	defer dispatcher.Stop()

	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())

	app := NewApplication(appID, "root.a", "testuser", testGroups, map[string]string{}, newMockSchedulerAPI())
	context.addApplicationToContext(app)

	app.sm.SetState("Accepted")
	app.onReservationStateChange()
	// app goes to running (no taskgroups defined)
	assertAppState(t, app, ApplicationStates().Running, 1*time.Second)

	// set taskGroups
	app.setTaskGroups([]TaskGroup{
		{
			Name:      testGroup1,
			MinMember: 1,
			MinResource: map[string]resource.Quantity{
				v1.ResourceCPU.String():    resource.MustParse("500m"),
				v1.ResourceMemory.String(): resource.MustParse("500Mi"),
			},
		},
		{
			Name:      testGroup2,
			MinMember: 2,
			MinResource: map[string]resource.Quantity{
				v1.ResourceCPU.String():    resource.MustParse("500m"),
				v1.ResourceMemory.String(): resource.MustParse("500Mi"),
			},
		},
	})
	app.sm.SetState("Accepted")
	app.onReservationStateChange()
	// app stays in accepted with taskgroup defined
	assertAppState(t, app, ApplicationStates().Accepted, 1*time.Second)

	task1 := NewTask("task0001", app, context, &v1.Pod{})
	task1.setTaskGroupName(testGroup1)
	task1.placeholder = true
	task2 := NewTask("task0002", app, context, &v1.Pod{})
	task2.setTaskGroupName(testGroup2)
	task2.placeholder = true
	// not placeholder, unknown group
	task3 := NewTask("task0003", app, context, &v1.Pod{})
	task3.setTaskGroupName("unknown")

	app.addTask(task1)
	app.addTask(task2)
	app.addTask(task3)
	app.setOriginatingTask(task1)

	// app stays in accepted with taskgroups defined none bound
	app.onReservationStateChange()
	assertAppState(t, app, ApplicationStates().Accepted, 1*time.Second)

	// app stays in accepted with taskgroups defined one unknown taskgroup not a placeholder
	// all tasks bound
	task1.sm.SetState("Bound")
	task2.sm.SetState("Bound")
	task3.sm.SetState("Bound")
	app.onReservationStateChange()
	assertAppState(t, app, ApplicationStates().Accepted, 1*time.Second)

	// app stays in accepted with taskgroups defined one unknown taskgroup
	task3.placeholder = true
	app.onReservationStateChange()
	assertAppState(t, app, ApplicationStates().Accepted, 1*time.Second)

	// app moves to running
	task3.setTaskGroupName(testGroup2)
	app.onReservationStateChange()
	assertAppState(t, app, ApplicationStates().Running, 1*time.Second)

	message := "placeholder has been allocated"
	reason := "GangScheduling"
	counter := 0
	// check that the event has been published
	err := utils.WaitForCondition(func() bool {
		for {
			select {
			case event := <-recorder.Events:
				print(event)
				if strings.Contains(event, reason) && strings.Contains(event, message) {
					counter++
					if counter == 4 {
						return true
					}
				}
			default:
				return false
			}
		}
	}, 5*time.Millisecond, time.Second)
	assert.NilError(t, err, "event should have been emitted")
}

func TestTaskRemoval(t *testing.T) {
	app := NewApplication(appID, "root.a", "testuser", testGroups, map[string]string{}, newMockSchedulerAPI())
	context := initContextForTest()

	// "Reserving" state
	app.SetState(ApplicationStates().Reserving)
	task := NewTask("task0001", app, context, &v1.Pod{})
	phTask := NewTaskPlaceholder("ph-task0001", app, context, &v1.Pod{})
	app.addTask(task)
	task.sm.SetState(TaskStates().Completed)
	phTask.sm.SetState(TaskStates().Completed)
	app.Schedule()
	assert.Equal(t, 0, len(app.getTasks(TaskStates().Completed)))

	// "Running" state
	app.SetState(ApplicationStates().Running)
	task = NewTask("task0002", app, context, &v1.Pod{})
	app.addTask(task)
	task.sm.SetState(TaskStates().Completed)
	app.Schedule()
	assert.Equal(t, 0, len(app.getTasks(TaskStates().Completed)))
}

func TestDeferredReleaseOnAccept(t *testing.T) {
	context := initContextForTest()
	mockedAPI, ok := context.apiProvider.(*client.MockedAPIProvider)
	assert.Assert(t, ok, "expecting MockedAPIProvider")

	removeCalled := false
	mockScheduler := newMockSchedulerAPI()
	mockScheduler.UpdateApplicationFn = func(request *si.ApplicationRequest) error {
		if len(request.New) > 0 {
			return nil
		}
		if len(request.Remove) == 1 {
			removeCalled = true
			assert.Equal(t, request.Remove[0].ApplicationID, "deferred-app")
			assert.Equal(t, request.Remove[0].PartitionName, constants.DefaultPartition)
		}
		return nil
	}

	mockedAPI.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		t.Fatal("unexpected allocation update during deferred release flow")
		return nil
	})

	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "pod-deferred-release",
			UID:  "task-deferred-01",
		},
		Spec: v1.PodSpec{},
	}

	app := NewApplication("deferred-app", "root.default", "testuser", testGroups, map[string]string{}, mockScheduler)
	context.addApplicationToContext(app)
	task := NewTask("task-deferred-01", app, context, pod)
	app.addTask(task)

	err := app.handle(NewSubmitApplicationEvent(app.applicationID))
	assert.NilError(t, err)
	assert.Equal(t, app.GetApplicationState(), ApplicationStates().Submitted)

	err = task.handle(NewSimpleTaskEvent(app.applicationID, task.taskID, CompleteTask))
	assert.NilError(t, err)
	assert.Equal(t, task.GetTaskState(), TaskStates().Completed)
	assert.Equal(t, mockedAPI.GetSchedulerAPIUpdateAllocationCount(), int32(0))

	err = app.handle(NewSimpleApplicationEvent(app.applicationID, AcceptApplication))
	assert.NilError(t, err)
	assert.Equal(t, app.GetApplicationState(), ApplicationStates().Accepted)
	assert.Assert(t, removeCalled, "expected RemoveApplication request to scheduler core")
	assert.Assert(t, context.GetApplication(app.applicationID) == nil, "app should be removed from shim cache")
}

func TestTryAddReleasableTaskDedupe(t *testing.T) {
	app := NewApplication("app-dedupe", "root.default", "testuser", testGroups, map[string]string{}, newMockSchedulerAPI())
	task := &Task{taskID: task01}

	assert.Assert(t, app.tryAddReleasableTask(task))
	assert.Assert(t, app.tryAddReleasableTask(task))
	assert.Equal(t, len(app.releaseableTasks), 1)
}

func TestApplicationString(t *testing.T) {
	app := NewApplication(appID, "root.a", "testuser", testGroups, map[string]string{}, newMockSchedulerAPI())
	assert.Equal(t, app.String(), fmt.Sprintf("applicationID: %s, queue: root.a, partition: %s, currentState: %s",
		appID, constants.DefaultPartition, ApplicationStates().New))
}

// TestTaskMapReadersAreRaceFree covers the readers that run without the application lock while
// the pod informer adds tasks under it. These readers used to walk taskMap unsynchronised.
func TestTaskMapReadersAreRaceFree(t *testing.T) {
	readers := []struct {
		name string
		read func(app *Application)
	}{
		{"AreAllTasksTerminated", func(app *Application) { _ = app.AreAllTasksTerminated() }},
		{"String", func(app *Application) { _ = app.String() }},
		{"Schedule", func(app *Application) { app.Schedule() }},
	}

	for _, reader := range readers {
		t.Run(reader.name, func(t *testing.T) {
			context := initContextForTest()
			app := NewApplication(appID, "root.a", "testuser", testGroups, map[string]string{}, newMockSchedulerAPI())
			context.addApplicationToContext(app)
			app.SetState(ApplicationStates().Accepted)
			// Task groups prevent skipReservationStage from returning before it walks taskMap.
			app.setTaskGroups([]TaskGroup{{Name: testGroup1, MinMember: 2}})

			const taskCount = 200
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(2)

			go func() {
				defer wg.Done()
				<-start
				for i := range taskCount {
					taskID := fmt.Sprintf("task-%d", i)
					pod := &v1.Pod{ObjectMeta: apis.ObjectMeta{Name: taskID, UID: types.UID(taskID)}}
					app.addTask(NewTask(taskID, app, context, pod))
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				for range taskCount {
					reader.read(app)
				}
			}()

			close(start)
			wg.Wait()

			assert.Equal(t, len(app.GetNewTasks()), taskCount)
			assert.Assert(t, !app.AreAllTasksTerminated())
		})
	}
}

// TestAcceptRemovesApplicationUnderContextLock covers the removal of an application that has no
// live task left by the time the core accepts it. The delete used to run under the application
// lock only, while the scheduling loop lists the applications on every tick.
func TestAcceptRemovesApplicationUnderContextLock(t *testing.T) {
	context := initContextForTest()

	const appCount = 50
	apps := make([]*Application, 0, appCount)
	for i := range appCount {
		app := NewApplication(fmt.Sprintf("app-%d", i), "root.a", "testuser", testGroups, map[string]string{}, newMockSchedulerAPI())
		context.addApplicationToContext(app)
		task := addTaskHelper(context, app, fmt.Sprintf("task-%d", i))
		assert.NilError(t, app.handle(NewSubmitApplicationEvent(app.applicationID)))
		assert.NilError(t, task.handle(NewSimpleTaskEvent(app.applicationID, task.taskID, CompleteTask)))
		apps = append(apps, app)
	}

	start := make(chan struct{})
	acceptErrs := make([]error, appCount)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		for i, app := range apps {
			acceptErrs[i] = app.handle(NewSimpleApplicationEvent(app.applicationID, AcceptApplication))
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for range appCount {
			context.GetAllApplications()
		}
	}()

	close(start)
	wg.Wait()

	for _, err := range acceptErrs {
		assert.NilError(t, err)
	}
	assert.Equal(t, len(context.GetAllApplications()), 0)
}

// TestDeferredReleaseReadsTaskFieldsUnderTaskLock covers the release replay that runs when the
// application still has live tasks. It read the task fields that the core callback writes when
// an allocation lands, without holding the task lock.
func TestDeferredReleaseReadsTaskFieldsUnderTaskLock(t *testing.T) {
	context := initContextForTest()
	app := NewApplication(appID, "root.a", "testuser", testGroups, map[string]string{}, newMockSchedulerAPI())
	context.addApplicationToContext(app)

	deferred := addTaskHelper(context, app, "task-deferred")
	addTaskHelper(context, app, "task-running")

	assert.NilError(t, app.handle(NewSubmitApplicationEvent(app.applicationID)))
	assert.NilError(t, deferred.handle(NewSimpleTaskEvent(app.applicationID, deferred.taskID, CompleteTask)))
	assert.Equal(t, len(app.releaseableTasks), 1)

	start := make(chan struct{})
	var acceptErr error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		acceptErr = app.handle(NewSimpleApplicationEvent(app.applicationID, AcceptApplication))
	}()
	go func() {
		defer wg.Done()
		<-start
		deferred.setAllocationKey("alloc-01")
	}()

	close(start)
	wg.Wait()

	assert.NilError(t, acceptErr)
	assert.Equal(t, app.GetApplicationState(), ApplicationStates().Accepted)
	assert.Assert(t, context.GetApplication(app.applicationID) != nil, "app with a live task must stay in the cache")
}

func addTaskHelper(context *Context, app *Application, taskID string) *Task {
	pod := &v1.Pod{ObjectMeta: apis.ObjectMeta{Name: taskID, UID: types.UID(taskID)}}
	task := NewTask(taskID, app, context, pod)
	app.addTask(task)
	return task
}

func (ctx *Context) addApplicationToContext(app *Application) {
	app.setContext(ctx)
	ctx.lock.Lock()
	defer ctx.lock.Unlock()
	ctx.applications[app.applicationID] = app
}

// Acceptance and task completion can race. Every deferred release must be
// drained or sent directly, without losing or duplicating a task.
func TestDeferredReleasesConcurrentWithAccept(t *testing.T) {
	ctx := initContextForTest()
	provider, ok := ctx.apiProvider.(*client.MockedAPIProvider)
	assert.Assert(t, ok)
	app := NewApplication("concurrent-release-app", "root.default", "user", nil, nil, newMockSchedulerAPI())
	app.sm.SetState(ApplicationStates().Submitted)
	// Keep the app alive so acceptance flushes task releases instead of removing it.
	app.addTask(NewTask("live-task", app, ctx, &v1.Pod{}))
	var mu sync.Mutex
	released := make(map[string]int)
	provider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		mu.Lock()
		defer mu.Unlock()
		for _, release := range request.Releases.AllocationsToRelease {
			released[release.AllocationKey]++
		}
		return nil
	})
	const taskCount = 32
	tasks := make([]*Task, taskCount)
	for i := range tasks {
		tasks[i] = NewTask(fmt.Sprintf("task-%d", i), app, ctx, &v1.Pod{})
		app.addTask(tasks[i])
	}
	// Ensure the flush path is exercised even if acceptance wins the race below.
	assert.NilError(t, tasks[0].handle(NewSimpleTaskEvent(app.applicationID, tasks[0].taskID, CompleteTask)))
	start := make(chan struct{})
	done := make(chan error, taskCount)
	for _, task := range tasks[1:] {
		go func() {
			<-start
			done <- task.handle(NewSimpleTaskEvent(app.applicationID, task.taskID, CompleteTask))
		}()
	}
	go func() {
		<-start
		done <- app.handle(NewSimpleApplicationEvent(app.applicationID, AcceptApplication))
	}()
	close(start)
	deadline := time.After(5 * time.Second)
	for range taskCount {
		select {
		case err := <-done:
			assert.NilError(t, err)
		case <-deadline:
			t.Fatal("acceptance and task completion did not finish")
		}
	}
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, len(released), taskCount)
	for _, task := range tasks {
		assert.Equal(t, released[task.taskID], 1)
	}
	assert.Equal(t, len(app.releaseableTasks), 0)
}
