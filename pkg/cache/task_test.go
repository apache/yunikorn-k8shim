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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gotest.tools/v3/assert"
	v1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	k8sEvents "k8s.io/client-go/tools/events"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/names"

	"github.com/apache/yunikorn-k8shim/pkg/cache/external"
	"github.com/apache/yunikorn-k8shim/pkg/client"
	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
	"github.com/apache/yunikorn-k8shim/pkg/common/events"
	"github.com/apache/yunikorn-k8shim/pkg/common/utils"
	"github.com/apache/yunikorn-k8shim/pkg/dispatcher"
	"github.com/apache/yunikorn-k8shim/pkg/locking"
	"github.com/apache/yunikorn-k8shim/pkg/plugin/predicates"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

func TestTaskStateTransitions(t *testing.T) {
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())

	mockedSchedulerApi := newMockSchedulerAPI()
	mockedContext := initContextForTest()
	resources := make(map[v1.ResourceName]resource.Quantity)
	containers := make([]v1.Container, 0)
	containers = append(containers, v1.Container{
		Name: "container-01",
		Resources: v1.ResourceRequirements{
			Requests: resources,
		},
	})
	pod := &v1.Pod{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: "pod-resource-test-00001",
			UID:  "UID-00001",
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	}

	app := NewApplication("app01", "root.default",
		"bob", testGroups, map[string]string{}, mockedSchedulerApi)
	task := NewTask("task01", app, mockedContext, pod)
	assert.Equal(t, task.GetTaskState(), TaskStates().New)

	// new task
	event0 := NewSimpleTaskEvent(task.applicationID, task.taskID, InitTask)
	err := task.handle(event0)
	assert.NilError(t, err, "failed to handle InitTask event")
	assert.Equal(t, task.GetTaskState(), TaskStates().Pending)

	// submit task to the scheduler-core
	event1 := NewSubmitTaskEvent(app.applicationID, task.taskID)
	err = task.handle(event1)
	assert.NilError(t, err, "failed to handle SubmitTask event")
	assert.Equal(t, task.GetTaskState(), TaskStates().Scheduling)

	// allocated
	event2 := NewAllocateTaskEvent(app.applicationID, task.taskID, string(pod.UID), "node-1")
	err = task.handle(event2)
	assert.NilError(t, err, "failed to handle AllocateTask event")
	assert.Equal(t, task.GetTaskState(), TaskStates().Allocated)

	// bound
	event3 := NewBindTaskEvent(app.applicationID, task.taskID)
	err = task.handle(event3)
	assert.NilError(t, err, "failed to handle BindTask event")
	assert.Equal(t, task.GetTaskState(), TaskStates().Bound)
	waitForPodBindSuccessful(t, recorder)

	// complete
	event4 := NewSimpleTaskEvent(app.applicationID, task.taskID, CompleteTask)
	err = task.handle(event4)
	assert.NilError(t, err, "failed to handle CompleteTask event")
	assert.Equal(t, task.GetTaskState(), TaskStates().Completed)
}

func TestTaskIllegalEventHandling(t *testing.T) {
	mockedSchedulerApi := newMockSchedulerAPI()
	mockedContext := initContextForTest()
	resources := make(map[v1.ResourceName]resource.Quantity)
	containers := make([]v1.Container, 0)
	containers = append(containers, v1.Container{
		Name: "container-01",
		Resources: v1.ResourceRequirements{
			Requests: resources,
		},
	})
	pod := &v1.Pod{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: "pod-resource-test-00001",
			UID:  "UID-00001",
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	}

	app := NewApplication("app01", "root.default",
		"bob", testGroups, map[string]string{}, mockedSchedulerApi)
	task := NewTask("task01", app, mockedContext, pod)
	assert.Equal(t, task.GetTaskState(), TaskStates().New)

	// new task
	event0 := NewSimpleTaskEvent(task.applicationID, task.taskID, InitTask)
	err := task.handle(event0)
	assert.NilError(t, err, "failed to handle InitTask event")
	assert.Equal(t, task.GetTaskState(), TaskStates().Pending)

	// verify illegal event handling logic
	event2 := NewAllocateTaskEvent(app.applicationID, task.taskID, string(pod.UID), "node-1")
	err = task.handle(event2)
	if err == nil {
		t.Fatal("expecting an error, event AllocateTask is illegal when task is Pending")
	}

	// task state should not have changed
	assert.Equal(t, task.GetTaskState(), TaskStates().Pending)
}

//nolint:funlen
func TestReleaseTaskAllocation(t *testing.T) {
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())

	mockedSchedulerApi := newMockSchedulerAPI()
	mockedContext := initContextForTest()
	apiProvider := mockedContext.apiProvider
	mockedApiProvider, ok := apiProvider.(*client.MockedAPIProvider)
	assert.Assert(t, ok, "expecting MockedAPIProvider")

	resources := make(map[v1.ResourceName]resource.Quantity)
	containers := make([]v1.Container, 0)
	containers = append(containers, v1.Container{
		Name: "container-01",
		Resources: v1.ResourceRequirements{
			Requests: resources,
		},
	})
	pod := &v1.Pod{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: "pod-resource-test-00001",
			UID:  "task01",
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	}

	app := NewApplication("app01", "root.default",
		"bob", testGroups, map[string]string{}, mockedSchedulerApi)
	task := NewTask("task01", app, mockedContext, pod)
	assert.Equal(t, task.GetTaskState(), TaskStates().New)

	// new task
	event0 := NewSimpleTaskEvent(task.applicationID, task.taskID, InitTask)
	err := task.handle(event0)
	assert.NilError(t, err, "failed to handle InitTask event")
	assert.Equal(t, task.GetTaskState(), TaskStates().Pending)

	// submit task to the scheduler-core
	event1 := NewSubmitTaskEvent(app.applicationID, task.taskID)
	err = task.handle(event1)
	assert.NilError(t, err, "failed to handle SubmitTask event")
	assert.Equal(t, task.GetTaskState(), TaskStates().Scheduling)

	// allocated
	event2 := NewAllocateTaskEvent(app.applicationID, task.taskID, string(pod.UID), "node-1")
	err = task.handle(event2)
	assert.NilError(t, err, "failed to handle AllocateTask event")
	assert.Equal(t, task.GetTaskState(), TaskStates().Allocated)

	// bound
	event3 := NewBindTaskEvent(app.applicationID, task.taskID)
	err = task.handle(event3)
	assert.NilError(t, err, "failed to handle BindTask event")
	assert.Equal(t, task.GetTaskState(), TaskStates().Bound)
	waitForPodBindSuccessful(t, recorder)

	// the mocked update function does nothing than verify the coming messages
	// this is to verify we are sending correct info to the scheduler core
	mockedApiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		assert.Assert(t, request.Releases != nil)
		assert.Assert(t, request.Releases.AllocationsToRelease != nil)
		assert.Equal(t, request.Releases.AllocationsToRelease[0].ApplicationID, app.applicationID)
		assert.Equal(t, request.Releases.AllocationsToRelease[0].PartitionName, "default")
		assert.Equal(t, request.Releases.AllocationsToRelease[0].AllocationKey, "task01")
		return nil
	})

	// complete
	task.application.sm.SetState(ApplicationStates().Running)
	event4 := NewSimpleTaskEvent(app.applicationID, task.taskID, CompleteTask)
	err = task.handle(event4)
	assert.NilError(t, err, "failed to handle CompleteTask event")
	assert.Equal(t, task.GetTaskState(), TaskStates().Completed)
	// 2 updates call, 1 for submit, 1 for release
	assert.Equal(t, mockedApiProvider.GetSchedulerAPIUpdateAllocationCount(), int32(2))

	// New to Failed, no AllocationKey is set (only ask is released)
	task = NewTask("task01", app, mockedContext, pod)
	mockedApiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		assert.Assert(t, request.Releases != nil)
		assert.Assert(t, request.Releases.AllocationsToRelease != nil)
		assert.Equal(t, request.Releases.AllocationsToRelease[0].ApplicationID, app.applicationID)
		assert.Equal(t, request.Releases.AllocationsToRelease[0].AllocationKey, "task01")
		assert.Equal(t, request.Releases.AllocationsToRelease[0].PartitionName, "default")
		assert.Equal(t, request.Releases.AllocationsToRelease[0].TerminationType, si.TerminationType_STOPPED_BY_RM)
		return nil
	})
	err = task.handle(NewFailTaskEvent(app.applicationID, "task01", "test failure"))
	assert.NilError(t, err, "failed to handle FailTask event")

	// Scheduling to Failed, AllocationKey is set (ask+allocation are both released)
	task = NewTask("task01", app, mockedContext, pod)
	task.setAllocationKey("task01")
	task.sm.SetState(TaskStates().Scheduling)
	mockedApiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		assert.Assert(t, request.Releases != nil)
		assert.Assert(t, request.Releases.AllocationsToRelease != nil)
		assert.Equal(t, request.Releases.AllocationsToRelease[0].ApplicationID, app.applicationID)
		assert.Equal(t, request.Releases.AllocationsToRelease[0].PartitionName, "default")
		assert.Equal(t, request.Releases.AllocationsToRelease[0].AllocationKey, "task01")
		assert.Equal(t, request.Releases.AllocationsToRelease[0].TerminationType, si.TerminationType_STOPPED_BY_RM)
		return nil
	})
	err = task.handle(NewFailTaskEvent(app.applicationID, "task01", "test failure"))
	assert.NilError(t, err, "failed to handle FailTask event")
}

// Bound can be reached before the binding goroutine records its final event.
// Wait for that event before the test replaces the global recorder.
func waitForPodBindSuccessful(t *testing.T, recorder *k8sEvents.FakeRecorder) {
	t.Helper()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for {
		select {
		case event := <-recorder.Events:
			if strings.HasPrefix(event, "Normal PodBindSuccessful ") {
				return
			}
		case <-timer.C:
			t.Fatal("timed out waiting for PodBindSuccessful")
		}
	}
}

func TestReleaseTaskAsk(t *testing.T) {
	mockedSchedulerApi := newMockSchedulerAPI()
	mockedContext := initContextForTest()
	apiProvider := mockedContext.apiProvider
	mockedApiProvider, ok := apiProvider.(*client.MockedAPIProvider)
	if !ok {
		t.Fatal("expecting MockedAPIProvider")
	}

	resources := make(map[v1.ResourceName]resource.Quantity)
	containers := make([]v1.Container, 0)
	containers = append(containers, v1.Container{
		Name: "container-01",
		Resources: v1.ResourceRequirements{
			Requests: resources,
		},
	})
	pod := &v1.Pod{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: "pod-resource-test-00001",
			UID:  "UID-00001",
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	}

	app := NewApplication("app01", "root.default",
		"bob", testGroups, map[string]string{}, mockedSchedulerApi)
	task := NewTask("task01", app, mockedContext, pod)
	assert.Equal(t, task.GetTaskState(), TaskStates().New)

	// new task
	event0 := NewSimpleTaskEvent(task.applicationID, task.taskID, InitTask)
	err := task.handle(event0)
	assert.NilError(t, err, "failed to handle InitTask event")

	assert.Equal(t, task.GetTaskState(), TaskStates().Pending)

	// submit task to the scheduler-core
	// the task will be at scheduling state from this point on
	event1 := NewSubmitTaskEvent(app.applicationID, task.taskID)
	err = task.handle(event1)
	assert.NilError(t, err, "failed to handle SubmitTask event")
	assert.Equal(t, task.GetTaskState(), TaskStates().Scheduling)

	// the mocked update function does nothing than verify the coming messages
	// this is to verify we are sending correct info to the scheduler core
	mockedApiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		assert.Assert(t, request.Releases != nil)
		assert.Assert(t, request.Releases.AllocationsToRelease != nil)
		assert.Equal(t, request.Releases.AllocationsToRelease[0].ApplicationID, app.applicationID)
		assert.Equal(t, request.Releases.AllocationsToRelease[0].PartitionName, "default")
		assert.Equal(t, request.Releases.AllocationsToRelease[0].AllocationKey, task.taskID)
		return nil
	})

	// complete
	task.application.sm.SetState(ApplicationStates().Running)
	event4 := NewSimpleTaskEvent(app.applicationID, task.taskID, CompleteTask)
	err = task.handle(event4)
	assert.NilError(t, err, "failed to handle CompleteTask event")
	assert.Equal(t, task.GetTaskState(), TaskStates().Completed)
	// 2 updates call, 1 for submit, 1 for release
	assert.Equal(t, mockedApiProvider.GetSchedulerAPIUpdateAllocationCount(), int32(2))
}

func TestCreateTask(t *testing.T) {
	time0 := time.Now()
	mockedContext := initContextForTest()
	mockedSchedulerAPI := newMockSchedulerAPI()
	app := NewApplication("app01", "root.default",
		"bob", testGroups, map[string]string{}, mockedSchedulerAPI)

	// pod has timestamp defined
	pod0 := &v1.Pod{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pod-00",
			UID:               "UID-00",
			CreationTimestamp: metav1.Time{Time: time0},
		},
	}

	// pod has no timestamp defined
	pod1 := &v1.Pod{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: "pod-00",
			UID:  "UID-00",
		},
	}

	// make sure the time is passed in to the task
	task0 := NewTask("task00", app, mockedContext, pod0)
	assert.Equal(t, task0.createTime, time0)

	// if pod doesn't have timestamp defined, uses the default value
	task1 := NewTask("task01", app, mockedContext, pod1)
	assert.Equal(t, task1.createTime, time.Time{})
}

func TestSortTasks(t *testing.T) {
	time0 := time.Now()
	time1 := time0.Add(10 * time.Millisecond)
	time2 := time1.Add(10 * time.Millisecond)

	mockedContext := initContextForTest()
	mockedSchedulerAPI := newMockSchedulerAPI()
	app := NewApplication("app01", "root.default",
		"bob", testGroups, map[string]string{}, mockedSchedulerAPI)

	pod0 := &v1.Pod{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pod-00",
			UID:               "UID-00",
			CreationTimestamp: metav1.Time{Time: time0},
		},
	}

	pod1 := &v1.Pod{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pod-01",
			UID:               "UID-01",
			CreationTimestamp: metav1.Time{Time: time1},
		},
	}

	pod2 := &v1.Pod{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pod-02",
			UID:               "UID-02",
			CreationTimestamp: metav1.Time{Time: time2},
		},
	}

	task0 := NewTask("task00", app, mockedContext, pod0)
	task1 := NewTask("task01", app, mockedContext, pod1)
	task2 := NewTask("task02", app, mockedContext, pod2)
	app.addTask(task0)
	app.addTask(task1)
	app.addTask(task2)

	tasks := app.GetNewTasks()
	assert.Equal(t, len(tasks), 3)
	assert.Equal(t, tasks[0], task0)
	assert.Equal(t, tasks[1], task1)
	assert.Equal(t, tasks[2], task2)
}

func TestIsTerminated(t *testing.T) {
	mockedContext := initContextForTest()
	mockedSchedulerAPI := newMockSchedulerAPI()
	app := NewApplication("app01", "root.default",
		"bob", testGroups, map[string]string{}, mockedSchedulerAPI)
	pod := &v1.Pod{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: "pod-01",
			UID:  "UID-01",
		},
	}
	task := NewTask("task01", app, mockedContext, pod)
	// set task states to non-terminated
	task.sm.SetState(TaskStates().Pending)
	res := task.isTerminated()
	assert.Equal(t, res, false)

	// set task states to terminated
	task.sm.SetState(TaskStates().Failed)
	res = task.isTerminated()
	assert.Equal(t, res, true)
}

func TestSetTaskGroup(t *testing.T) {
	mockedContext := initContextForTest()
	mockedSchedulerAPI := newMockSchedulerAPI()
	app := NewApplication("app01", "root.default",
		"bob", testGroups, map[string]string{}, mockedSchedulerAPI)
	pod := &v1.Pod{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: "pod-01",
			UID:  "UID-01",
		},
	}
	task := NewTask("task01", app, mockedContext, pod)
	task.setTaskGroupName("test-group")
	assert.Equal(t, task.GetTaskGroupName(), "test-group")
}

//nolint:funlen
func TestHandleSubmitTaskEvent(t *testing.T) {
	mockedContext, mockedSchedulerAPI := initContextAndAPIProviderForTest()
	var allocRequest *si.AllocationRequest
	mockedSchedulerAPI.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		allocRequest = request
		return nil
	})

	preemptNever := v1.PreemptNever
	preemptLowerPriority := v1.PreemptLowerPriority
	priorityClass := &schedulingv1.PriorityClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "preempt-self-1000",
			Annotations: map[string]string{
				constants.AnnotationAllowPreemption: "true",
			},
		},
		Value:            1000,
		PreemptionPolicy: &preemptNever,
	}
	mockedContext.addPriorityClass(priorityClass)
	priorityClass2 := &schedulingv1.PriorityClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "preempt-others-1001",
			Annotations: map[string]string{
				constants.AnnotationAllowPreemption: "false",
			},
		},
		Value:            1001,
		PreemptionPolicy: &preemptLowerPriority,
	}
	mockedContext.addPriorityClass(priorityClass2)
	rt := &recorderTime{
		time: int64(0),
		lock: &locking.RWMutex{},
	}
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
		Name: "container-01",
		Resources: v1.ResourceRequirements{
			Requests: resources,
		},
	})
	var priority int32 = 1000
	pod1 := &v1.Pod{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: "pod-test-00001",
			UID:  "UID-00001",
		},
		Spec: v1.PodSpec{
			Containers:        containers,
			Priority:          &priority,
			PriorityClassName: "preempt-self-1000",
			PreemptionPolicy:  &preemptNever,
		},
	}
	var priority2 int32 = 1001
	pod2 := &v1.Pod{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: "pod-test-00002",
			UID:  "UID-00002",
			Annotations: map[string]string{
				constants.AnnotationTaskGroupName: "test-task-group",
			},
		},
		Spec: v1.PodSpec{
			Containers:        containers,
			Priority:          &priority2,
			PriorityClassName: "preempt-others-1001",
			PreemptionPolicy:  &preemptLowerPriority,
		},
	}
	appID := "app-test-001"
	app := NewApplication(appID, "root.abc", "testuser", testGroups, map[string]string{}, mockedSchedulerAPI.GetAPIs().SchedulerAPI)
	task1 := NewTask("task01", app, mockedContext, pod1)
	task2 := NewTask("task02", app, mockedContext, pod2)
	task1.sm.SetState(TaskStates().Pending)
	task2.sm.SetState(TaskStates().Pending)
	// pod without taskGroup name
	event1 := NewSubmitTaskEvent(app.applicationID, task1.taskID)
	err := task1.handle(event1)
	assert.NilError(t, err, "failed to handle SubmitTask event")
	assert.Equal(t, task1.GetTaskState(), TaskStates().Scheduling)
	assert.Equal(t, rt.time, int64(1))
	assert.Assert(t, allocRequest != nil)
	assert.Equal(t, len(allocRequest.Allocations), 1)
	assert.Equal(t, allocRequest.Allocations[0].Priority, int32(1000))
	assert.Assert(t, allocRequest.Allocations[0].PreemptionPolicy != nil)
	assert.Assert(t, allocRequest.Allocations[0].PreemptionPolicy.AllowPreemptSelf)
	assert.Assert(t, !allocRequest.Allocations[0].PreemptionPolicy.AllowPreemptOther)
	allocRequest = nil
	rt.time = 0
	// pod with taskGroup name
	event2 := NewSubmitTaskEvent(app.applicationID, task2.taskID)
	err = task2.handle(event2)
	assert.NilError(t, err, "failed to handle SubmitTask event")
	assert.Equal(t, task2.GetTaskState(), TaskStates().Scheduling)
	assert.Equal(t, rt.time, int64(2))
	assert.Assert(t, allocRequest != nil)
	assert.Equal(t, len(allocRequest.Allocations), 1)
	assert.Equal(t, allocRequest.Allocations[0].Priority, int32(1001))
	assert.Assert(t, allocRequest.Allocations[0].PreemptionPolicy != nil)
	assert.Assert(t, !allocRequest.Allocations[0].PreemptionPolicy.AllowPreemptSelf)
	assert.Assert(t, allocRequest.Allocations[0].PreemptionPolicy.AllowPreemptOther)
}

func TestSimultaneousTaskCompleteAndAllocate(t *testing.T) {
	const (
		podUID    = "UID-00001"
		appID     = "app-test-001"
		queueName = "root.abc"
	)
	mockedContext := initContextForTest()
	mockedAPIProvider, ok := mockedContext.apiProvider.(*client.MockedAPIProvider)
	assert.Equal(t, ok, true)

	resources := make(map[v1.ResourceName]resource.Quantity)
	containers := make([]v1.Container, 0)
	containers = append(containers, v1.Container{
		Name: "container-01",
		Resources: v1.ResourceRequirements{
			Requests: resources,
		},
	})

	pod1 := &v1.Pod{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: "pod-test-00001",
			UID:  podUID,
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	}

	// simulate app has one task waiting for core's allocation
	app := NewApplication(appID, queueName, "user", testGroups, map[string]string{}, mockedAPIProvider.GetAPIs().SchedulerAPI)
	task1 := NewTask(podUID, app, mockedContext, pod1)
	task1.sm.SetState(TaskStates().Scheduling)

	// notify task complete
	// because the task is in Scheduling state,
	// here we expect to trigger a UpdateRequest that contains a releaseAllocationAsk request
	mockedAPIProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		assert.Equal(t, len(request.Releases.AllocationsToRelease), 1,
			"allocationsToRelease is not in the expected length")
		askToRelease := request.Releases.AllocationsToRelease[0]
		assert.Equal(t, askToRelease.ApplicationID, appID)
		assert.Equal(t, askToRelease.AllocationKey, podUID)
		return nil
	})
	ev := NewSimpleTaskEvent(appID, task1.GetTaskID(), CompleteTask)
	err := task1.handle(ev)
	assert.NilError(t, err, "failed to handle CompleteTask event")
	assert.Equal(t, task1.GetTaskState(), TaskStates().Completed)

	// simulate the core responses us an allocation
	// the task is already completed, we need to make sure the allocation
	// can be released from the core to avoid resource leak
	alloc := &si.Allocation{
		AllocationKey: string(pod1.UID),
		NodeID:        "fake-node",
		ApplicationID: appID,
		PartitionName: "default",
	}
	mockedAPIProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		assert.Equal(t, len(request.Releases.AllocationsToRelease), 1,
			"allocationsToRelease is not in the expected length")
		allocToRelease := request.Releases.AllocationsToRelease[0]
		assert.Equal(t, allocToRelease.ApplicationID, alloc.ApplicationID)
		assert.Equal(t, allocToRelease.AllocationKey, alloc.AllocationKey)
		return nil
	})
	ev1 := NewAllocateTaskEvent(app.GetApplicationID(), alloc.AllocationKey, alloc.AllocationKey, alloc.NodeID)
	err = task1.handle(ev1)
	assert.NilError(t, err, "failed to handle AllocateTask event")
	assert.Equal(t, task1.GetTaskState(), TaskStates().Completed)
}

func TestUpdatePodCondition(t *testing.T) {
	condition := v1.PodCondition{
		Type:   v1.ContainersReady,
		Status: v1.ConditionTrue,
		Reason: v1.PodReasonSchedulingGated,
	}

	pod := &v1.Pod{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: "pod-test-00001",
		},
		Status: v1.PodStatus{
			Phase: v1.PodPending,
		},
	}
	app := NewApplication(appID, "root.default", "user", testGroups, map[string]string{}, nil)
	task := NewTask("pod-1", app, nil, pod)
	updated, podCopy := task.UpdatePodCondition(&condition)
	assert.Equal(t, true, updated)
	assert.Equal(t, 1, len(podCopy.Status.Conditions))
	assert.Equal(t, v1.ConditionTrue, podCopy.Status.Conditions[0].Status)
	assert.Equal(t, v1.ContainersReady, podCopy.Status.Conditions[0].Type)
	assert.Equal(t, v1.PodReasonSchedulingGated, podCopy.Status.Conditions[0].Reason)
	assert.Equal(t, v1.PodPending, podCopy.Status.Phase)
	assert.Equal(t, 1, len(task.podStatus.Conditions))
	assert.Equal(t, v1.ConditionTrue, task.podStatus.Conditions[0].Status)
	assert.Equal(t, v1.ContainersReady, task.podStatus.Conditions[0].Type)
	assert.Equal(t, v1.PodReasonSchedulingGated, task.podStatus.Conditions[0].Reason)
	assert.Equal(t, v1.PodPending, task.podStatus.Phase)

	podWithCondition := &v1.Pod{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: "pod-test-00001",
		},
		Status: v1.PodStatus{
			Phase: v1.PodPending,
			Conditions: []v1.PodCondition{
				condition,
			},
		},
	}
	app = NewApplication(appID, "root.default", "user", testGroups, map[string]string{}, nil)
	task = NewTask("pod-1", app, nil, podWithCondition)

	// no update
	updated, podCopy = task.UpdatePodCondition(&condition)
	assert.Equal(t, false, updated)
	assert.Equal(t, 1, len(task.podStatus.Conditions))
	assert.Equal(t, v1.ConditionTrue, task.podStatus.Conditions[0].Status)
	assert.Equal(t, v1.ContainersReady, task.podStatus.Conditions[0].Type)
	assert.Equal(t, v1.PodPending, task.podStatus.Phase)
	assert.Equal(t, v1.PodReasonSchedulingGated, task.podStatus.Conditions[0].Reason)
	assert.Equal(t, 1, len(podCopy.Status.Conditions))
	assert.Equal(t, v1.ConditionTrue, podCopy.Status.Conditions[0].Status)
	assert.Equal(t, v1.ContainersReady, podCopy.Status.Conditions[0].Type)
	assert.Equal(t, v1.PodPending, podCopy.Status.Phase)
	assert.Equal(t, v1.PodReasonSchedulingGated, podCopy.Status.Conditions[0].Reason)

	// update status & reason
	condition.Status = v1.ConditionFalse
	condition.Reason = v1.PodReasonUnschedulable
	updated, podCopy = task.UpdatePodCondition(&condition)
	assert.Equal(t, true, updated)
	assert.Equal(t, 1, len(task.podStatus.Conditions))
	assert.Equal(t, v1.ConditionFalse, task.podStatus.Conditions[0].Status)
	assert.Equal(t, v1.ContainersReady, task.podStatus.Conditions[0].Type)
	assert.Equal(t, v1.PodPending, task.podStatus.Phase)
	assert.Equal(t, v1.PodReasonUnschedulable, task.podStatus.Conditions[0].Reason)
	assert.Equal(t, 1, len(podCopy.Status.Conditions))
	assert.Equal(t, v1.ConditionFalse, podCopy.Status.Conditions[0].Status)
	assert.Equal(t, v1.ContainersReady, podCopy.Status.Conditions[0].Type)
	assert.Equal(t, v1.PodPending, podCopy.Status.Phase)
	assert.Equal(t, v1.PodReasonUnschedulable, podCopy.Status.Conditions[0].Reason)
}

//nolint:funlen
func TestCheckPodMetadataBeforeScheduling(t *testing.T) {
	app := NewApplication(appID1, "root.default", "user", testGroups, map[string]string{}, nil)

	rt := &recorderTime{
		time: int64(0),
		lock: &locking.RWMutex{},
	}
	mr := events.NewMockedRecorder()
	mr.OnEventf = func() {
		rt.lock.Lock()
		defer rt.lock.Unlock()
		rt.time++
	}
	events.SetRecorder(mr)
	defer events.SetRecorder(events.NewMockedRecorder())

	testCases := []struct {
		name                      string
		pod                       *v1.Pod
		expectedWarningEventCount int64
	}{
		{
			name: "regular",
			pod: &v1.Pod{
				TypeMeta: metav1.TypeMeta{
					Kind:       "Pod",
					APIVersion: "v1",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name: podName1,
					Labels: map[string]string{
						constants.CanonicalLabelApplicationID: appID1,
						constants.CanonicalLabelQueueName:     queueNameA,
					},
				},
				Spec: v1.PodSpec{
					SchedulerName: constants.SchedulerName,
				},
			},
			expectedWarningEventCount: 0,
		},
		{
			name: "inconsistent app id label",
			pod: &v1.Pod{
				TypeMeta: metav1.TypeMeta{
					Kind:       "Pod",
					APIVersion: "v1",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name: podName1,
					Labels: map[string]string{
						constants.CanonicalLabelApplicationID: appID1,
						constants.CanonicalLabelQueueName:     queueNameA,
						constants.LabelApplicationID:          appID2,
					},
				},
				Spec: v1.PodSpec{
					SchedulerName: constants.SchedulerName,
				},
			},
			expectedWarningEventCount: 1,
		},
		{
			name: "inconsistent app id annotation",
			pod: &v1.Pod{
				TypeMeta: metav1.TypeMeta{
					Kind:       "Pod",
					APIVersion: "v1",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name: podName1,
					Labels: map[string]string{
						constants.CanonicalLabelApplicationID: appID1,
						constants.CanonicalLabelQueueName:     queueNameA,
					},
					Annotations: map[string]string{
						constants.AnnotationApplicationID: appID2,
					},
				},
				Spec: v1.PodSpec{
					SchedulerName: constants.SchedulerName,
				},
			},
			expectedWarningEventCount: 1,
		},
		{
			name: "inconsistent queue label",
			pod: &v1.Pod{
				TypeMeta: metav1.TypeMeta{
					Kind:       "Pod",
					APIVersion: "v1",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name: podName1,
					Labels: map[string]string{
						constants.CanonicalLabelApplicationID: appID1,
						constants.CanonicalLabelQueueName:     queueNameA,
						constants.LabelQueueName:              queueNameB,
					},
				},
				Spec: v1.PodSpec{
					SchedulerName: constants.SchedulerName,
				},
			},
			expectedWarningEventCount: 1,
		},
		{
			name: "inconsistent queue annotation",
			pod: &v1.Pod{
				TypeMeta: metav1.TypeMeta{
					Kind:       "Pod",
					APIVersion: "v1",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name: podName1,
					Labels: map[string]string{
						constants.CanonicalLabelApplicationID: appID1,
						constants.CanonicalLabelQueueName:     queueNameA,
					},
					Annotations: map[string]string{
						constants.CanonicalLabelQueueName: queueNameB,
					},
				},
				Spec: v1.PodSpec{
					SchedulerName: constants.SchedulerName,
				},
			},
			expectedWarningEventCount: 1,
		},
		{
			name: "inconsistent app id and queue",
			pod: &v1.Pod{
				TypeMeta: metav1.TypeMeta{
					Kind:       "Pod",
					APIVersion: "v1",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name: podName1,
					Labels: map[string]string{
						constants.CanonicalLabelApplicationID: appID1,
						constants.CanonicalLabelQueueName:     queueNameA,
						constants.LabelApplicationID:          appID2,
						constants.LabelQueueName:              queueNameB,
					},
				},
				Spec: v1.PodSpec{
					SchedulerName: constants.SchedulerName,
				},
			},
			expectedWarningEventCount: 2,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// reset to 0 before every iteration
			rt.time = 0
			task := NewTask("task", app, nil, tc.pod)
			task.checkPodMetadataBeforeScheduling()
			assert.Equal(t, rt.time, tc.expectedWarningEventCount)
		})
	}
}

// newRollbackTask creates a task in Scheduling state with allocationKey and nodeName set,
// ready to exercise rollbackOnAssumePodFailure.
func newRollbackTask(ctx *Context, allocationKey, nodeID string) *Task {
	app := NewApplication(appID1, queueNameA, testUser, testGroups, map[string]string{},
		ctx.apiProvider.GetAPIs().SchedulerAPI)
	pod := &v1.Pod{
		TypeMeta:   metav1.TypeMeta{Kind: "Pod", APIVersion: "v1"},
		ObjectMeta: metav1.ObjectMeta{Name: "rollback-pod", UID: types.UID(allocationKey)},
	}
	task := NewTask(allocationKey, app, ctx, pod)
	task.sm.SetState(TaskStates().Scheduling)
	task.allocationKey = allocationKey
	task.nodeName = nodeID
	return task
}

// TestRollbackOnAssumePodFailure_ClearsStateAndSendsRelease verifies the happy-path:
// allocationKey and nodeName are cleared, a Warning "AssumePodFailed" event is posted,
// and a SCHEDULING_FAILED_ON_RM release request is sent to the scheduler core.
func TestRollbackOnAssumePodFailure_ClearsStateAndSendsRelease(t *testing.T) {
	mockedContext, apiProvider := initContextAndAPIProviderForTest()

	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())

	var rollbackSent atomic.Bool
	apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		if request.Releases != nil {
			for _, rel := range request.Releases.AllocationsToRelease {
				if rel.TerminationType == si.TerminationType_SCHEDULING_FAILED_ON_RM &&
					rel.AllocationKey == taskUID1 {
					rollbackSent.Store(true)
				}
			}
		}
		return nil
	})

	task := newRollbackTask(mockedContext, taskUID1, fakeNodeName)
	task.rollbackOnAssumePodFailure(taskUID1, fakeNodeName)

	assert.Equal(t, "", task.GetAllocationKey(), "allocationKey should be cleared after rollback")
	assert.Equal(t, "", task.GetNodeName(), "nodeName should be cleared after rollback")
	assert.Assert(t, rollbackSent.Load(), "SCHEDULING_FAILED_ON_RM release request should be sent to scheduler")

	assert.Equal(t, 1, len(recorder.Events), "expected one AssumePodFailed event")
	event := <-recorder.Events
	assert.Assert(t, strings.Contains(event, "AssumePodFailed"), "event should contain AssumePodFailed reason")
}

// TestRollbackOnAssumePodFailure_UpdateAllocationError verifies that if the scheduler
// API returns an error, the task state (allocationKey, nodeName) is still cleaned up
// and the function does not panic.
func TestRollbackOnAssumePodFailure_UpdateAllocationError(t *testing.T) {
	mockedContext, apiProvider := initContextAndAPIProviderForTest()
	events.SetRecorder(events.NewMockedRecorder())
	defer events.SetRecorder(events.NewMockedRecorder())

	apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		return fmt.Errorf("scheduler unavailable")
	})

	task := newRollbackTask(mockedContext, taskUID1, fakeNodeName)
	// Must not panic even when UpdateAllocation fails.
	task.rollbackOnAssumePodFailure(taskUID1, fakeNodeName)

	assert.Equal(t, "", task.GetAllocationKey(), "allocationKey should be cleared even when UpdateAllocation errors")
	assert.Equal(t, "", task.GetNodeName(), "nodeName should be cleared even when UpdateAllocation errors")
}

// TestRollbackOnAssumePodFailure_NilSchedulerAPI verifies that rollbackOnAssumePodFailure
// does not panic when the scheduler API is nil, and still clears the allocation state.
func TestRollbackOnAssumePodFailure_NilSchedulerAPI(t *testing.T) {
	mockedContext, _ := initContextAndAPIProviderForTest()
	events.SetRecorder(events.NewMockedRecorder())
	defer events.SetRecorder(events.NewMockedRecorder())

	// Simulate a context where the scheduler API is not available.
	mockedContext.apiProvider.GetAPIs().SchedulerAPI = nil

	task := newRollbackTask(mockedContext, taskUID1, fakeNodeName)
	// Must not panic with a nil SchedulerAPI.
	task.rollbackOnAssumePodFailure(taskUID1, fakeNodeName)

	assert.Equal(t, "", task.GetAllocationKey(), "allocationKey should be cleared even with nil SchedulerAPI")
	assert.Equal(t, "", task.GetNodeName(), "nodeName should be cleared even with nil SchedulerAPI")
}

// newBindTestPod returns a minimal pod usable for exercising the bind path.
func newBindTestPod(name, uid string) *v1.Pod {
	var volumes []v1.Volume
	volumes = append(volumes, v1.Volume{
		Name:         "test",
		VolumeSource: v1.VolumeSource{},
	})
	return &v1.Pod{
		TypeMeta:   metav1.TypeMeta{Kind: "Pod", APIVersion: "v1"},
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(uid)},
		Spec: v1.PodSpec{
			Volumes: volumes,
		},
	}
}

// newDRATestPod returns a minimal pod usable for exercising the dra bindings
func newDRATestPod(name, uid string) *v1.Pod {
	var claims []v1.PodResourceClaim
	claim := v1.PodResourceClaim{
		Name: "test",
	}
	claims = append(claims, claim)
	draPod := &v1.Pod{
		TypeMeta:   metav1.TypeMeta{Kind: "Pod", APIVersion: "v1"},
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(uid)},
		Spec: v1.PodSpec{
			ResourceClaims: claims,
		},
	}
	return draPod
}

// setShortBindBackoff shrinks the bind retry backoff so tests do not wait for the
// production schedule, and returns a restore function.
func setShortBindBackoff(steps int) func() {
	original := retryBackoff
	retryBackoff = wait.Backoff{Steps: steps, Duration: time.Millisecond}
	return func() { retryBackoff = original }
}

// TestRescheduleOnBindFailure_ClearsStateAndReschedules verifies that a bind failure
// clears the allocation, moves the task back to Scheduling, and sends a
// SCHEDULING_FAILED_ON_RM release so the core can re-schedule on a different node.
func TestRescheduleOnBindFailure_ClearsStateAndReschedules(t *testing.T) {
	mockedContext, apiProvider := initContextAndAPIProviderForTest()
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())

	var rollbackSent atomic.Bool
	apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		if request.Releases != nil {
			for _, rel := range request.Releases.AllocationsToRelease {
				if rel.TerminationType == si.TerminationType_SCHEDULING_FAILED_ON_RM &&
					rel.AllocationKey == taskUID1 {
					rollbackSent.Store(true)
				}
			}
		}
		return nil
	})

	task := newRollbackTask(mockedContext, taskUID1, fakeNodeName)
	mockedContext.schedulerCache.UpdateNode(nodeForTest(fakeNodeName, "10G", "10"))
	pod := task.GetTaskPod().DeepCopy()
	pod.Spec.NodeName = fakeNodeName
	mockedContext.schedulerCache.AssumePod(pod)
	task.sm.SetState(TaskStates().Allocated)
	pm := NewMockPredicateManager(false, false, false, false, false)
	mockedContext.predManager = pm
	unreserved := false
	pm.unreserveFn = func(_ *v1.Pod, _ *framework.CycleState, _ string) { unreserved = true }
	task.rescheduleOnBindFailure(taskUID1, fakeNodeName, framework.NewCycleState(), "PodBindFailure", "bind failed, it will be retried")

	assert.Equal(t, TaskStates().Scheduling, task.GetTaskState(), "task should be back in Scheduling after bind failure")
	assert.Equal(t, "", task.GetAllocationKey(), "allocationKey should be cleared")
	assert.Equal(t, "", task.GetNodeName(), "nodeName should be cleared")
	assert.Assert(t, !mockedContext.schedulerCache.IsAssumedPod(taskUID1), "pod should not be assumed")
	assert.Equal(t, "", mockedContext.schedulerCache.GetPod(taskUID1).Spec.NodeName, "pod nodeName should be cleared")
	assert.Equal(t, 0, len(mockedContext.schedulerCache.GetNode(fakeNodeName).GetPods()), "node should not count the pod")
	assert.Assert(t, !unreserved, "unreserve should not be called for a pod without claims")
	assert.Assert(t, rollbackSent.Load(), "SCHEDULING_FAILED_ON_RM release request should be sent")
	assert.Assert(t, len(recorder.Events) >= 1, "a bind failure event should be posted")
}

// TestPostTaskAllocated_BindRetrySucceeds verifies that a transient pod bind failure is
// retried and, once it succeeds, the task stays Allocated without being rolled back.
func TestPostTaskAllocated_BindRetrySucceeds(t *testing.T) {
	mockedContext, apiProvider := initContextAndAPIProviderForTest()
	events.SetRecorder(events.NewMockedRecorder())
	defer events.SetRecorder(events.NewMockedRecorder())
	defer setShortBindBackoff(5)()
	dispatcher.Start()
	defer dispatcher.Stop()

	var bindCalls atomic.Int32
	apiProvider.MockBindFn(func(_ *v1.Pod, _ string) error {
		if bindCalls.Add(1) < 3 {
			return fmt.Errorf("transient bind error")
		}
		return nil
	})

	app := NewApplication(appID1, queueNameA, testUser, testGroups, map[string]string{},
		apiProvider.GetAPIs().SchedulerAPI)
	task := NewTask(taskUID1, app, mockedContext, newBindTestPod("bind-retry-pod", "bind-retry-uid"))
	task.sm.SetState(TaskStates().Scheduling)

	err := task.handle(NewAllocateTaskEvent(app.applicationID, task.taskID, taskUID1, fakeNodeName))
	assert.NilError(t, err, "failed to handle AllocateTask event")

	err = utils.WaitForCondition(func() bool {
		return bindCalls.Load() == 3 && task.GetTaskSchedulingState() == TaskSchedAllocated
	}, 10*time.Millisecond, 3*time.Second)
	assert.NilError(t, err, "pod bind did not succeed after retries")
	assert.Equal(t, TaskStates().Allocated, task.GetTaskState(), "task should remain Allocated after a successful bind")
	assert.Equal(t, fakeNodeName, task.GetNodeName(), "node assignment should be kept after a successful bind")
}

// TestPostTaskAllocated_BindExhaustedReschedules verifies that when pod binding keeps
// failing, the allocation is rolled back and the task returns to Scheduling.
func TestPostTaskAllocated_BindExhaustedReschedules(t *testing.T) {
	mockedContext, apiProvider := initContextAndAPIProviderForTest()
	events.SetRecorder(events.NewMockedRecorder())
	defer events.SetRecorder(events.NewMockedRecorder())
	defer setShortBindBackoff(2)()

	apiProvider.MockBindFn(func(_ *v1.Pod, _ string) error {
		return fmt.Errorf("permanent bind error")
	})

	var rollbackSent atomic.Bool
	apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		if request.Releases != nil {
			for _, rel := range request.Releases.AllocationsToRelease {
				if rel.TerminationType == si.TerminationType_SCHEDULING_FAILED_ON_RM {
					rollbackSent.Store(true)
				}
			}
		}
		return nil
	})

	app := NewApplication(appID1, queueNameA, testUser, testGroups, map[string]string{},
		apiProvider.GetAPIs().SchedulerAPI)
	task := NewTask(taskUID1, app, mockedContext, newBindTestPod("bind-fail-pod", "bind-fail-uid"))
	task.sm.SetState(TaskStates().Scheduling)

	err := task.handle(NewAllocateTaskEvent(app.applicationID, task.taskID, taskUID1, fakeNodeName))
	assert.NilError(t, err, "failed to handle AllocateTask event")

	err = utils.WaitForCondition(func() bool {
		return task.GetTaskState() == TaskStates().Scheduling && rollbackSent.Load()
	}, 10*time.Millisecond, 3*time.Second)
	assert.NilError(t, err, "task should be moved back to Scheduling after bind exhaustion")
	assert.Equal(t, "", task.GetAllocationKey(), "allocationKey should be cleared after rollback")
	assert.Equal(t, "", task.GetNodeName(), "nodeName should be cleared after rollback")
	assert.Assert(t, rollbackSent.Load(), "SCHEDULING_FAILED_ON_RM release request should be sent")
}

// TestPostTaskAllocatedWithReservePlugins verifies that a failed DRA or volume bind is rolled back, and that
// Unreserve runs once unless no Reserve was kept.
func TestPostTaskAllocatedWithReservePlugins(t *testing.T) {
	events.SetRecorder(events.NewMockedRecorder())
	defer events.SetRecorder(events.NewMockedRecorder())
	defer setShortBindBackoff(5)()
	dispatcher.Start()
	defer dispatcher.Stop()

	tests := []struct {
		name             string
		noReservation    bool
		volumeOnly       bool // a PVC and no resource claim
		failPreBind      bool
		failPodBind      bool
		removePod        bool
		removeNode       bool
		noNode           bool
		shouldReschedule bool
		unreserveCalls   int32
	}{
		{name: "success"},
		{name: "no reservation", noReservation: true, shouldReschedule: true},
		{name: "fail prebind", failPreBind: true, shouldReschedule: true, unreserveCalls: 1},
		{name: "volume", volumeOnly: true},
		{name: "fail volume prebind", volumeOnly: true, failPreBind: true, shouldReschedule: true, unreserveCalls: 1},
		{name: "fail pod bind", failPodBind: true, shouldReschedule: true, unreserveCalls: 1},
		{name: "pod removed during pod bind", failPodBind: true, removePod: true, shouldReschedule: true, unreserveCalls: 1},
		{name: "node removed during pod bind", failPodBind: true, removeNode: true, shouldReschedule: true, unreserveCalls: 1},
		{name: "node removed before prebind", noNode: true, shouldReschedule: true, unreserveCalls: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			draTestPod := newDRATestPod("dra-bind-fail-pod", "dra-bind-fail-uid")
			apis := client.NewMockedAPIProvider(false)
			if tt.volumeOnly {
				draTestPod.Spec.ResourceClaims = nil
				draTestPod.Spec.Volumes = []v1.Volume{{Name: "data", VolumeSource: v1.VolumeSource{
					PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: "data"},
				}}}
			}
			cache := external.NewSchedulerCache(apis.GetAPIs())
			node2 := nodeForTest(fakeNodeName, "10G", "10")
			cache.UpdateNode(node2)
			draTestPod.Spec.NodeName = node2.Name
			cache.UpdatePod(draTestPod)
			cycleState := framework.NewCycleState()
			cache.StoreCycleState(draTestPod, cycleState)
			if tt.noNode {
				cache.RemoveNode(node2)
			}

			pm := NewMockPredicateManager(false, false, false, false, tt.failPreBind)
			mockedContext, apiProvider := initContextWithMockedPredicateManager(apis, pm, cache)
			if tt.failPodBind {
				apiProvider.MockBindFn(func(_ *v1.Pod, _ string) error {
					if tt.removePod {
						cache.RemovePod(draTestPod)
					}
					if tt.removeNode {
						cache.RemoveNode(node2)
					}
					return fmt.Errorf("permanent bind error")
				})
			}

			var rollbackSent atomic.Bool
			apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
				if request.Releases != nil {
					for _, rel := range request.Releases.AllocationsToRelease {
						if rel.TerminationType == si.TerminationType_SCHEDULING_FAILED_ON_RM {
							rollbackSent.Store(true)
						}
					}
				}
				return nil
			})
			app := NewApplication(appID1, queueNameA, testUser, testGroups, map[string]string{},
				apiProvider.GetAPIs().SchedulerAPI)
			task := NewTask(taskUID1, app, mockedContext, draTestPod)
			task.sm.SetState(TaskStates().Scheduling)
			if !tt.noReservation {
				setReservation(task, cycleState, fakeNodeName)
			}

			var unreserved, unreservedLocked, unreservedWrongArgs atomic.Int32
			pm.unreserveFn = func(pod *v1.Pod, cs *framework.CycleState, nodeName string) {
				unreserved.Add(1)
				if pod.UID != draTestPod.UID || cs != cycleState || nodeName != fakeNodeName {
					unreservedWrongArgs.Add(1)
				}
				if !taskLockFree(task) {
					unreservedLocked.Add(1)
				}
			}

			err := task.handle(NewAllocateTaskEvent(app.applicationID, task.taskID, taskUID1, fakeNodeName))
			assert.NilError(t, err, "failed to handle AllocateTask event")
			if tt.shouldReschedule {
				err = utils.WaitForCondition(func() bool {
					return task.GetTaskState() == TaskStates().Scheduling && rollbackSent.Load()
				}, 10*time.Millisecond, 3*time.Second)
				assert.NilError(t, err, "task should be moved back to Scheduling after bind exhaustion")
				assert.Equal(t, "", task.GetAllocationKey(), "allocationKey should be cleared after rollback")
				assert.Equal(t, "", task.GetNodeName(), "nodeName should be cleared after rollback")
				assert.Assert(t, rollbackSent.Load(), "SCHEDULING_FAILED_ON_RM release request should be sent")
				assert.Equal(t, int32(0), unreservedLocked.Load(), "unreserve should not run with the task lock held")
			} else {
				// wait for the bind goroutine to return: its deferred DeleteCycleState clears the cycle state
				err = utils.WaitForCondition(func() bool {
					return task.GetTaskSchedulingState() == TaskSchedAllocated && cache.GetCycleState(draTestPod) == nil
				}, 10*time.Millisecond, 3*time.Second)
				assert.NilError(t, err, "pod should be bound")
				assert.Assert(t, !rollbackSent.Load(), "SCHEDULING_FAILED_ON_RM release request should not be sent")
				assert.Assert(t, getReservation(task) == nil, "the bind should take the reservation")
			}
			assert.Equal(t, tt.unreserveCalls, unreserved.Load(), "unexpected number of unreserve calls")
			assert.Equal(t, int32(0), unreservedWrongArgs.Load(), "unreserve should get the pod, cycle state and node of the bind")
		})
	}
}

// taskLockFree reports whether the task lock can be taken within a second. It runs on its own goroutine,
// so a lock held by the caller fails the check instead of hanging.
func taskLockFree(task *Task) bool {
	free := make(chan struct{})
	go func() {
		task.lock.Lock()
		close(free)
		task.lock.Unlock()
	}()
	select {
	case <-free:
		return true
	case <-time.After(time.Second):
		return false
	}
}

// getReservation returns a copy of the reservation on the task, nil if it has none.
func getReservation(task *Task) *reservation {
	task.lock.RLock()
	defer task.lock.RUnlock()
	if task.reservation == nil {
		return nil
	}
	kept := *task.reservation
	return &kept
}

// setReservation puts a reservation on the task, as reserve does after a successful Reserve.
func setReservation(task *Task, cycleState *framework.CycleState, nodeName string) {
	task.lock.Lock()
	defer task.lock.Unlock()
	task.reservation = &reservation{cycleState: cycleState, nodeName: nodeName}
}

func TestNeedsReserve(t *testing.T) {
	claim := v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}
	ephemeral := v1.VolumeSource{Ephemeral: &v1.EphemeralVolumeSource{}}
	configMap := v1.VolumeSource{ConfigMap: &v1.ConfigMapVolumeSource{}}
	tests := []struct {
		name   string
		claims []v1.PodResourceClaim
		volume *v1.VolumeSource
		want   bool
	}{
		{name: "nothing to reserve"},
		{name: "resource claim", claims: []v1.PodResourceClaim{{Name: "gpu"}}, want: true},
		{name: "volume claim", volume: &claim, want: true},
		{name: "ephemeral volume", volume: &ephemeral, want: true},
		{name: "config map", volume: &configMap},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pod := &v1.Pod{Spec: v1.PodSpec{ResourceClaims: tt.claims}}
			if tt.volume != nil {
				pod.Spec.Volumes = []v1.Volume{{Name: "data", VolumeSource: *tt.volume}}
			}
			assert.Equal(t, needsReserve(pod), tt.want)
		})
	}
}

// TestRescheduleOnBindFailure_CompletedTask verifies that a task which ended during the bind is not rolled back:
// its allocation is released already, only the Reserve is undone.
func TestRescheduleOnBindFailure_CompletedTask(t *testing.T) {
	mockedContext, apiProvider := initContextAndAPIProviderForTest()
	var released atomic.Bool
	apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		released.Store(true)
		return nil
	})
	task := newRollbackTask(mockedContext, taskUID1, fakeNodeName)
	task.pod.Spec.Volumes = []v1.Volume{{Name: "data", VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}
	task.sm.SetState(TaskStates().Completed)
	pm := NewMockPredicateManager(false, false, false, false, false)
	mockedContext.predManager = pm
	unreserved := false
	pm.unreserveFn = func(_ *v1.Pod, _ *framework.CycleState, _ string) { unreserved = true }

	task.rescheduleOnBindFailure(taskUID1, fakeNodeName, framework.NewCycleState(), "PodBindFailure", "bind failed, it will be retried")

	assert.Equal(t, TaskStates().Completed, task.GetTaskState(), "a completed task should stay completed")
	assert.Assert(t, unreserved, "the Reserve should be undone")
	assert.Assert(t, !released.Load(), "no release request should be sent")
}

// TestPostTaskAllocatedUnreserveBeforeDelay verifies that a failed volume PreBind undoes the Reserve before the wait,
// so that its devices are free while the rollback is pending.
func TestPostTaskAllocatedUnreserveBeforeDelay(t *testing.T) {
	original := retryBackoff
	retryBackoff = wait.Backoff{Steps: 1, Duration: time.Second}
	defer func() { retryBackoff = original }()
	dispatcher.Start()
	defer dispatcher.Stop()
	task, pm, apiProvider := newDRAReserveTest(t, false, TaskStates().Scheduling)
	setReservation(task, framework.NewCycleState(), fakeNodeName)
	pm.preBindErr = &predicates.PluginError{Plugin: names.VolumeBinding, Message: "rejected"}
	var unreserved, released atomic.Int64
	pm.unreserveFn = func(*v1.Pod, *framework.CycleState, string) { unreserved.CompareAndSwap(0, time.Now().UnixNano()) }
	apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		if request.Releases != nil {
			released.CompareAndSwap(0, time.Now().UnixNano())
		}
		return nil
	})

	err := task.handle(NewAllocateTaskEvent(task.application.applicationID, task.taskID, taskUID1, fakeNodeName))
	assert.NilError(t, err, "failed to handle AllocateTask event")

	err = utils.WaitForCondition(func() bool { return released.Load() != 0 }, 10*time.Millisecond, 10*time.Second)
	assert.NilError(t, err, "the allocation was not rolled back")
	assert.Assert(t, unreserved.Load() != 0, "the Reserve was not undone")
	waited := time.Duration(released.Load() - unreserved.Load())
	assert.Assert(t, waited >= time.Second, "the rollback followed Unreserve after %v, expected at least 1s", waited)
}

func TestVolumeBindDelay(t *testing.T) {
	task := &Task{}
	rejected := &predicates.PluginError{Plugin: names.VolumeBinding, Message: "rejected"}
	assert.Equal(t, task.volumeBindDelay(rejected), time.Second)
	assert.Equal(t, task.volumeBindDelay(rejected), 2*time.Second)
	for _, err := range []error{
		&predicates.PluginError{Plugin: names.VolumeBinding, Message: "binding volumes: timed out"},
		&predicates.PluginError{Plugin: names.DynamicResources, Message: "rejected"},
		ErrorNodeNotFound,
	} {
		assert.Equal(t, task.volumeBindDelay(err), time.Duration(0), err.Error())
	}
	// an error that is not delayed does not lengthen the next delay
	for _, want := range []time.Duration{4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second} {
		assert.Equal(t, task.volumeBindDelay(rejected), want)
	}
}

func TestBindFailure(t *testing.T) {
	volume := v1.Volume{Name: "data", VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}
	both := &v1.Pod{Spec: v1.PodSpec{ResourceClaims: []v1.PodResourceClaim{{Name: "gpu"}}, Volumes: []v1.Volume{volume}}}
	volumeOnly := &v1.Pod{Spec: v1.PodSpec{Volumes: []v1.Volume{volume}}}
	tests := []struct {
		name   string
		pod    *v1.Pod
		err    error
		reason string
		msg    string
	}{
		{name: "volume plugin", pod: both, err: &predicates.PluginError{Plugin: names.VolumeBinding}, reason: "PodVolumesBindFailure", msg: "volumes"},
		{name: "DRA plugin", pod: both, err: &predicates.PluginError{Plugin: names.DynamicResources}, reason: "PodDRABindFailure", msg: "dra"},
		{name: "no plugin, claims", pod: both, err: ErrorCycleStateNotFound, reason: "PodDRABindFailure", msg: "dra"},
		{name: "no plugin, volume", pod: volumeOnly, err: ErrorNodeNotFound, reason: "PodVolumesBindFailure", msg: "volumes"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reason, msg := bindFailure(tt.pod, tt.err)
			assert.Equal(t, reason, tt.reason)
			assert.Equal(t, msg, tt.msg)
		})
	}
}

func TestLeavingSchedulingDeletesDRAReservation(t *testing.T) {
	tests := map[string]events.TaskEvent{
		"complete": NewSimpleTaskEvent(appID1, taskUID1, CompleteTask),
		"reject":   NewRejectTaskEvent(appID1, taskUID1, "rejected"),
		"fail":     NewFailTaskEvent(appID1, taskUID1, "failed"),
		"kill":     NewSimpleTaskEvent(appID1, taskUID1, KillTask),
	}
	for name, event := range tests {
		t.Run(name, func(t *testing.T) {
			task, pm, _ := newDRAReserveTest(t, false, TaskStates().Scheduling)
			pod := task.GetTaskPod()
			cycleState := framework.NewCycleState()
			setReservation(task, cycleState, fakeNodeName)
			var unreserved, wrongArgs, locked atomic.Int32
			pm.unreserveFn = func(p *v1.Pod, cs *framework.CycleState, nodeName string) {
				if p.UID != pod.UID || cs != cycleState || nodeName != fakeNodeName {
					wrongArgs.Add(1)
				}
				if !taskLockFree(task) {
					locked.Add(1)
				}
				unreserved.Add(1)
			}

			assert.NilError(t, task.handle(event), "failed to handle the event")
			err := utils.WaitForCondition(func() bool { return unreserved.Load() == 1 }, 10*time.Millisecond, 3*time.Second)
			assert.NilError(t, err, "the reservation should be undone")
			err = utils.WaitForCondition(func() bool { return task.context.schedulerCache.GetCycleState(pod) == nil }, 10*time.Millisecond, time.Second)
			assert.NilError(t, err, "the cycle state of the dropped reservation should be deleted")
			assert.Equal(t, int32(0), wrongArgs.Load(), "unreserve should get the pod, cycle state and node of the reservation")
			assert.Equal(t, int32(0), locked.Load(), "unreserve should not run with the task lock held")
			assert.Assert(t, getReservation(task) == nil, "the reservation should be deleted")
		})
	}
}

func TestPostTaskAllocatedWithPodUpdateDuringPreBind(t *testing.T) {
	dispatcher.Start()
	defer dispatcher.Stop()
	task, pm, _ := newDRAReserveTest(t, false, TaskStates().Scheduling)
	mockedContext, app, pod := task.context, task.application, task.GetTaskPod()
	cache := mockedContext.schedulerCache
	// PreBind must get the cycle state of the reservation, not the one in the cache
	cycleState := framework.NewCycleState()
	setReservation(task, cycleState, fakeNodeName)

	inPreBind, releasePreBind := make(chan struct{}), make(chan struct{})
	var wrongArgs atomic.Bool
	pm.preBindFn = func(p *v1.Pod, cs *framework.CycleState, nodeName string) {
		wrongArgs.Store(p.UID != pod.UID || cs != cycleState || nodeName != fakeNodeName)
		close(inPreBind)
		<-releasePreBind
	}
	err := task.handle(NewAllocateTaskEvent(app.applicationID, task.taskID, taskUID1, fakeNodeName))
	assert.NilError(t, err, "failed to handle AllocateTask event")
	select {
	case <-inPreBind:
	case <-time.After(time.Second):
		t.Fatal("the bind did not reach PreBind")
	}

	// as UpdatePod: hold the context lock, then wait in SetTaskPod for the task lock
	locked, updated := make(chan struct{}), make(chan struct{})
	go func() {
		mockedContext.lock.Lock()
		close(locked)
		mockedContext.updateYuniKornPod(appID1, pod, pod.DeepCopy())
		mockedContext.lock.Unlock()
		close(updated)
	}()
	select {
	case <-locked:
	case <-time.After(time.Second):
		t.Fatal("PreBind held the context lock")
	}
	close(releasePreBind)
	select {
	case <-updated:
	case <-time.After(3 * time.Second):
		t.Fatal("the pod update and the bind deadlocked")
	}
	err = utils.WaitForCondition(func() bool {
		return task.GetTaskSchedulingState() == TaskSchedAllocated && cache.GetCycleState(pod) == nil
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "pod should be bound")
	assert.Assert(t, !wrongArgs.Load(), "PreBind should get the pod, the cycle state of the reservation and the node")
}

// A release must not retain either FSM lock: core callbacks may update the
// recovered task state, and another task event may need the event mutex.
func TestTaskReleaseOutsideFSMLocks(t *testing.T) {
	for _, eventType := range []TaskEventType{CompleteTask, TaskFail, TaskAllocated} {
		for _, probe := range []string{"event mutex", "state mutex"} {
			t.Run(eventType.String()+"/"+probe, func(t *testing.T) {
				ctx := initContextForTest()
				provider, ok := ctx.apiProvider.(*client.MockedAPIProvider)
				assert.Assert(t, ok)
				app := NewApplication("release-app", "root.default", "user", nil, nil, newMockSchedulerAPI())
				app.sm.SetState(ApplicationStates().Running)
				task := NewTask("release-task", app, ctx, &v1.Pod{})
				var event events.TaskEvent
				switch eventType {
				case CompleteTask:
					event = NewSimpleTaskEvent(app.applicationID, task.taskID, CompleteTask)
				case TaskFail:
					event = NewFailTaskEvent(app.applicationID, task.taskID, "test failure")
				case TaskAllocated:
					task.sm.SetState(TaskStates().Completed)
					event = NewAllocateTaskEvent(app.applicationID, task.taskID, task.taskID, "node-1")
				}
				probeDone := make(chan struct{})
				called := false
				provider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
					called = true
					assert.Equal(t, request.Releases.AllocationsToRelease[0].AllocationKey, task.taskID)
					go func() {
						if probe == "event mutex" {
							task.sm.Can(CompleteTask.String())
						} else {
							task.sm.SetState(task.sm.Current())
						}
						close(probeDone)
					}()
					select {
					case <-probeDone:
					case <-time.After(time.Second):
						t.Errorf("release holds FSM %s", probe)
					}
					return nil
				})
				assert.NilError(t, task.handle(event))
				assert.Assert(t, called, "release must run, including Completed -> Completed")
				select {
				case <-probeDone:
				case <-time.After(time.Second):
					t.Fatal("FSM probe did not finish after event returned")
				}
			})
		}
	}
}

// Application event handlers hold app.lock while inspecting tasks. Task
// completion must therefore be able to defer its release without this lock.
func TestTaskDeferredReleaseWithApplicationLocked(t *testing.T) {
	ctx := initContextForTest()
	provider, ok := ctx.apiProvider.(*client.MockedAPIProvider)
	assert.Assert(t, ok)
	app := NewApplication("deferred-app", "root.default", "user", nil, nil, newMockSchedulerAPI())
	task := NewTask("deferred-task", app, ctx, &v1.Pod{})
	app.lock.Lock()
	done := make(chan error, 1)
	go func() {
		done <- task.handle(NewSimpleTaskEvent(app.applicationID, task.taskID, CompleteTask))
	}()
	select {
	case err := <-done:
		app.lock.Unlock()
		assert.NilError(t, err)
	case <-time.After(time.Second):
		app.lock.Unlock()
		assert.NilError(t, <-done)
		t.Fatal("task release waits for application lock")
	}
	assert.Equal(t, task.GetTaskState(), TaskStates().Completed)
	assert.Equal(t, len(app.releaseableTasks), 1)
	assert.Equal(t, provider.GetSchedulerAPIUpdateAllocationCount(), int32(0))
}
