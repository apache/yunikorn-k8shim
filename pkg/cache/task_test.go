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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	listersv1 "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	k8sEvents "k8s.io/client-go/tools/events"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/volumebinding"

	"github.com/apache/yunikorn-k8shim/pkg/cache/external"
	"github.com/apache/yunikorn-k8shim/pkg/client"
	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
	"github.com/apache/yunikorn-k8shim/pkg/common/events"
	"github.com/apache/yunikorn-k8shim/pkg/common/test"
	"github.com/apache/yunikorn-k8shim/pkg/common/utils"
	"github.com/apache/yunikorn-k8shim/pkg/dispatcher"
	"github.com/apache/yunikorn-k8shim/pkg/locking"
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
	mockedContext.schedulerCache.AssumePod(pod, true)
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

// TestPostTaskAllocated_BindNotFoundReleases verifies that binding a deleted pod is not
// retried, and that the allocation is released instead of rolled back.
func TestPostTaskAllocated_BindNotFoundReleases(t *testing.T) {
	mockedContext, apiProvider := initContextAndAPIProviderForTest()
	events.SetRecorder(events.NewMockedRecorder())
	defer events.SetRecorder(events.NewMockedRecorder())
	defer setShortBindBackoff(5)()

	var bindCalls atomic.Int32
	apiProvider.MockBindFn(func(pod *v1.Pod, _ string) error {
		bindCalls.Add(1)
		return apierrors.NewNotFound(v1.Resource("pods"), pod.Name)
	})

	var releaseSent, rollbackSent atomic.Bool
	apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		if request.Releases != nil {
			for _, rel := range request.Releases.AllocationsToRelease {
				switch {
				case rel.TerminationType == si.TerminationType_STOPPED_BY_RM && rel.AllocationKey == taskUID1:
					releaseSent.Store(true)
				case rel.TerminationType == si.TerminationType_SCHEDULING_FAILED_ON_RM:
					rollbackSent.Store(true)
				}
			}
		}
		return nil
	})

	app := NewApplication(appID1, queueNameA, testUser, testGroups, map[string]string{},
		apiProvider.GetAPIs().SchedulerAPI)
	app.sm.SetState(ApplicationStates().Running)
	pod := newBindTestPod("bind-deleted-pod", "bind-deleted-uid")
	task := NewTask(taskUID1, app, mockedContext, pod)
	task.sm.SetState(TaskStates().Scheduling)
	// the bind goroutine deletes the cycle state when it returns
	mockedContext.schedulerCache.StoreCycleState(pod, framework.NewCycleState())

	err := task.handle(NewAllocateTaskEvent(app.applicationID, task.taskID, taskUID1, fakeNodeName))
	assert.NilError(t, err, "failed to handle AllocateTask event")

	err = utils.WaitForCondition(func() bool {
		return mockedContext.schedulerCache.GetCycleState(pod) == nil
	}, 10*time.Millisecond, 3*time.Second)
	assert.NilError(t, err, "bind goroutine did not return")
	assert.Equal(t, int32(1), bindCalls.Load(), "a NotFound bind should not be retried")
	assert.Assert(t, releaseSent.Load(), "STOPPED_BY_RM release request should be sent")
	assert.Assert(t, !rollbackSent.Load(), "SCHEDULING_FAILED_ON_RM release request should not be sent")
	assert.Equal(t, TaskStates().Allocated, task.GetTaskState(), "task should stay Allocated until the pod delete completes it")
}

// TestPostTaskAllocatedWithDRABindings verifies that a failed DRA bind is rolled back unless the pod
// is gone, and that Unreserve runs once unless no Reserve was kept.
//
//nolint:funlen
func TestPostTaskAllocatedWithDRABindings(t *testing.T) {
	events.SetRecorder(events.NewMockedRecorder())
	defer events.SetRecorder(events.NewMockedRecorder())
	defer setShortBindBackoff(5)()
	dispatcher.Start()
	defer dispatcher.Stop()

	tests := []struct {
		name             string
		noReservation    bool
		failPreBind      bool
		failVolumeBind   bool
		failPodBind      bool
		podNotFound      bool
		removePod        bool
		removeNode       bool
		noNode           bool
		shouldReschedule bool
		unreserveCalls   int32
	}{
		{name: "success"},
		{name: "no reservation", noReservation: true, shouldReschedule: true},
		{name: "fail prebind", failPreBind: true, shouldReschedule: true, unreserveCalls: 1},
		{name: "fail volume bind", failVolumeBind: true, shouldReschedule: true, unreserveCalls: 1},
		{name: "fail pod bind", failPodBind: true, shouldReschedule: true, unreserveCalls: 1},
		{name: "pod removed during pod bind", failPodBind: true, removePod: true, shouldReschedule: true, unreserveCalls: 1},
		{name: "pod deleted before pod bind", failPodBind: true, podNotFound: true, unreserveCalls: 1},
		{name: "node removed during pod bind", failPodBind: true, removeNode: true, shouldReschedule: true, unreserveCalls: 1},
		{name: "node removed before prebind", noNode: true, shouldReschedule: true, unreserveCalls: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			draTestPod := newDRATestPod("dra-bind-fail-pod", "dra-bind-fail-uid")
			apis := client.NewMockedAPIProvider(false)
			if tt.failVolumeBind {
				draTestPod.Spec.Volumes = []v1.Volume{{Name: "test"}}
				apis.GetAPIs().VolumeBinder.(*test.VolumeBinderMock).EnableVolumeClaimsError("permanent volume bind error") //nolint:errcheck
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
					if tt.podNotFound {
						return apierrors.NewNotFound(v1.Resource("pods"), draTestPod.Name)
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
				setDRAReservation(task, cycleState, fakeNodeName)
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
			} else {
				// wait for the bind goroutine to return: its deferred DeleteCycleState clears the cycle state
				err = utils.WaitForCondition(func() bool {
					return cache.GetCycleState(draTestPod) == nil
				}, 10*time.Millisecond, 3*time.Second)
				assert.NilError(t, err, "bind goroutine did not return")
				assert.Equal(t, !tt.podNotFound, task.GetTaskSchedulingState() == TaskSchedAllocated, "only a bound pod should be TaskSchedAllocated")
				assert.Assert(t, !rollbackSent.Load(), "SCHEDULING_FAILED_ON_RM release request should not be sent")
				assert.Assert(t, getDRAReservation(task) == nil, "the bind should take the reservation")
			}
			assert.Equal(t, int32(0), unreservedLocked.Load(), "unreserve should not run with the task lock held")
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

// getDRAReservation returns a copy of the reservation on the task, nil if it has none.
func getDRAReservation(task *Task) *draReservation {
	task.lock.RLock()
	defer task.lock.RUnlock()
	if task.draReservation == nil {
		return nil
	}
	reservation := *task.draReservation
	return &reservation
}

// setDRAReservation puts a reservation on the task, as reserveDRA does after a successful Reserve.
func setDRAReservation(task *Task, cycleState *framework.CycleState, nodeName string) {
	task.lock.Lock()
	defer task.lock.Unlock()
	task.draReservation = &draReservation{cycleState: cycleState, nodeName: nodeName}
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
			setDRAReservation(task, cycleState, fakeNodeName)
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
			assert.Assert(t, getDRAReservation(task) == nil, "the reservation should be deleted")
		})
	}
}

func TestPostTaskAllocatedWithPodUpdateDuringPreBind(t *testing.T) {
	dispatcher.Start()
	defer dispatcher.Stop()
	task, pm, _ := newDRAReserveTest(t, false, TaskStates().Scheduling)
	mockedContext, app, pod := task.context, task.application, task.GetTaskPod()
	cache := mockedContext.schedulerCache
	cycleState := cache.GetCycleState(pod)
	setDRAReservation(task, cycleState, fakeNodeName)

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
	assert.Assert(t, !wrongArgs.Load(), "PreBind should get the pod, the cycle state in the cache and the node")
}

// TestPostTaskAllocated_VolumeBindExhaustedReschedules verifies that when volume binding
// keeps failing, the allocation is rolled back and the task returns to Scheduling.
func TestPostTaskAllocated_VolumeBindExhaustedReschedules(t *testing.T) {
	binder := test.NewVolumeBinderMock()
	binder.SetAllBound(false)
	binder.SetPodVolumes(&volumebinding.PodVolumes{})
	binder.EnableBindPodVolumesError("permanent volume bind error")
	mockedContext := initAssumePodTest(binder)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	defer setShortBindBackoff(2)()

	apiProvider := mockedContext.apiProvider.(*client.MockedAPIProvider) //nolint:errcheck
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

	// assume the pod so it is present in the scheduler cache with volumes not fully bound
	err := mockedContext.AssumePod(pod1UID, fakeNodeName)
	assert.NilError(t, err, "failed to assume pod")

	app := NewApplication(appID, queue, testUser, testGroups, map[string]string{},
		apiProvider.GetAPIs().SchedulerAPI)
	task := NewTask(pod1UID, app, mockedContext, newBindTestPod(podName1, pod1UID))
	task.sm.SetState(TaskStates().Scheduling)

	err = task.handle(NewAllocateTaskEvent(app.applicationID, task.taskID, pod1UID, fakeNodeName))
	assert.NilError(t, err, "failed to handle AllocateTask event")

	err = utils.WaitForCondition(func() bool {
		return task.GetTaskState() == TaskStates().Scheduling && rollbackSent.Load()
	}, 10*time.Millisecond, 3*time.Second)
	assert.NilError(t, err, "task should be moved back to Scheduling after volume bind exhaustion")
	assert.Equal(t, "", task.GetAllocationKey(), "allocationKey should be cleared after rollback")
	assert.Equal(t, "", task.GetNodeName(), "nodeName should be cleared after rollback")
	assert.Assert(t, rollbackSent.Load(), "SCHEDULING_FAILED_ON_RM release request should be sent")
}

// TestPostTaskAllocated_RevertsPodVolumes verifies that the volumes AssumePod assumed are reverted once
// when a bind fails before BindPodVolumes, and not when it fails later. A deleted pod is released, not rolled back.
func TestPostTaskAllocated_RevertsPodVolumes(t *testing.T) {
	deleteNode := func(ctx *Context, _ *test.VolumeBinderMock) {
		ctx.deleteNode(ctx.schedulerCache.GetNode(fakeNodeName).Node())
	}
	conflictVolumes := func(_ *Context, binder *test.VolumeBinderMock) {
		binder.SetConflictReasons("node(s) had volume node affinity conflict")
	}
	failVolumeBind := func(_ *Context, binder *test.VolumeBinderMock) {
		binder.EnableBindPodVolumesError("permanent volume bind error")
	}
	deleteAtLookup := func(ctx *Context, binder *test.VolumeBinderMock) {
		binder.MockFindPodVolumesFn(func() { ctx.DeletePod(ctx.schedulerCache.GetPod(pod1UID)) })
	}
	// the bind takes the volumes between the RemovePod and the revert of a delete
	removeAtLookup := func(ctx *Context, binder *test.VolumeBinderMock) {
		binder.MockFindPodVolumesFn(func() { ctx.schedulerCache.RemovePod(ctx.schedulerCache.GetPod(pod1UID)) })
	}
	deleteAtBind := func(ctx *Context, binder *test.VolumeBinderMock) {
		binder.MockBindPodVolumesFn(func() { ctx.DeletePod(ctx.schedulerCache.GetPod(pod1UID)) })
	}
	// the binder looks up the pod and the node in the listers, which can be ahead of the scheduler cache
	podNotFound := func(_ *Context, binder *test.VolumeBinderMock) {
		_, err := listersv1.NewPodLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, nil)).Pods(namespace).Get(podName1)
		binder.SetBindPodVolumesError(fmt.Errorf("binding volumes: pod does not exist any more: %w", err))
	}
	nodeNotFound := func(_ *Context, binder *test.VolumeBinderMock) {
		_, err := listersv1.NewNodeLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, nil)).Get(fakeNodeName)
		binder.SetBindPodVolumesError(fmt.Errorf("binding volumes: failed to get node: %w", err))
	}
	tests := []struct {
		name        string
		setup       func(ctx *Context, binder *test.VolumeBinderMock)
		deletesPod  bool
		releases    int32 // rolled back if 0
		volumeBinds int32
		podBinds    int32
		reverts     int
	}{
		{name: "node deleted before the volume bind", setup: deleteNode, reverts: 1},
		{name: "volume conflict before the volume bind", setup: conflictVolumes, reverts: 1},
		{name: "volume bind fails", setup: failVolumeBind, volumeBinds: 2},
		{name: "pod deleted during the volume lookup", setup: deleteAtLookup, deletesPod: true, releases: 2, reverts: 1},
		{name: "pod removed from the cache during the volume lookup", setup: removeAtLookup, volumeBinds: 1, podBinds: 2},
		{name: "pod deleted during the volume bind", setup: deleteAtBind, deletesPod: true, volumeBinds: 1, podBinds: 2},
		{name: "pod not found during the volume bind", setup: podNotFound, releases: 1, volumeBinds: 1},
		{name: "node not found during the volume bind", setup: nodeNotFound, volumeBinds: 1},
		{name: "pod bind fails after the volume bind", volumeBinds: 1, podBinds: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			binder := test.NewVolumeBinderMock()
			binder.SetAllBound(false)
			binder.SetPodVolumes(&volumebinding.PodVolumes{})
			mockedContext := initAssumePodTest(binder)
			defer dispatcher.UnregisterAllEventHandlers()
			defer dispatcher.Stop()
			defer setShortBindBackoff(2)()

			apiProvider := mockedContext.apiProvider.(*client.MockedAPIProvider) //nolint:errcheck
			var podBinds atomic.Int32
			apiProvider.MockBindFn(func(_ *v1.Pod, _ string) error {
				podBinds.Add(1)
				return fmt.Errorf("permanent bind error")
			})
			var rollbackSent atomic.Bool
			var releases atomic.Int32
			apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
				if request.Releases != nil {
					for _, rel := range request.Releases.AllocationsToRelease {
						switch rel.TerminationType {
						case si.TerminationType_SCHEDULING_FAILED_ON_RM:
							rollbackSent.Store(true)
						case si.TerminationType_STOPPED_BY_RM:
							releases.Add(1)
						}
					}
				}
				return nil
			})
			if tt.releases > 0 {
				// a New app defers releases
				mockedContext.getApplication(appID).sm.SetState(ApplicationStates().Running)
			}

			assert.NilError(t, mockedContext.AssumePod(pod1UID, fakeNodeName))
			if tt.setup != nil {
				tt.setup(mockedContext, binder)
			}
			appTask := mockedContext.getTask(appID, pod1UID)
			task := NewTask(pod1UID, mockedContext.getApplication(appID), mockedContext, newBindTestPod(podName1, pod1UID))
			task.sm.SetState(TaskStates().Scheduling)
			err := task.handle(NewAllocateTaskEvent(appID, task.taskID, pod1UID, fakeNodeName))
			assert.NilError(t, err, "failed to handle AllocateTask event")

			if tt.releases > 0 {
				// one from the bind, and one from the CompleteTask of a delete
				err = utils.WaitForCondition(func() bool { return releases.Load() == tt.releases }, 10*time.Millisecond, 3*time.Second)
				assert.NilError(t, err, "STOPPED_BY_RM release request should be sent")
				assert.Assert(t, !rollbackSent.Load(), "SCHEDULING_FAILED_ON_RM release request should not be sent")
			} else {
				err = utils.WaitForCondition(rollbackSent.Load, 10*time.Millisecond, 3*time.Second)
				assert.NilError(t, err, "SCHEDULING_FAILED_ON_RM release request should be sent")
			}
			assert.Equal(t, tt.reverts, binder.RevertCalledCount())
			assert.Equal(t, tt.volumeBinds, binder.GetBindCount(), "BindPodVolumes calls")
			assert.Equal(t, tt.podBinds, podBinds.Load(), "pod bind calls")
			if tt.deletesPod {
				// consume CompleteTask before stopping the dispatcher so it cannot reach the next test
				err = utils.WaitForCondition(func() bool { return appTask.GetTaskState() == TaskStates().Completed }, 10*time.Millisecond, time.Second)
				assert.NilError(t, err, "CompleteTask was not handled")
			}
		})
	}
}

// TestPostTaskAllocated_VolumeBindNoRetryOnBindingVolumesError verifies that when volume binding
// fails with a "binding volumes:" error, retries are stopped immediately and the allocation is rolled back.
func TestPostTaskAllocated_VolumeBindNoRetryOnBindingVolumesError(t *testing.T) {
	binder := test.NewVolumeBinderMock()
	binder.SetAllBound(false)
	binder.SetPodVolumes(&volumebinding.PodVolumes{})
	binder.EnableBindPodVolumesError("binding volumes: timed out waiting for volume binding")
	mockedContext := initAssumePodTest(binder)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	// Using a long backoff to prove it doesn't wait for retries
	origBackoff := retryBackoff
	retryBackoff = wait.Backoff{
		Steps:    5,
		Duration: 10 * time.Second,
		Factor:   2,
	}
	defer func() {
		retryBackoff = origBackoff
	}()

	apiProvider := mockedContext.apiProvider.(*client.MockedAPIProvider) //nolint:errcheck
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

	// assume the pod so it is present in the scheduler cache with volumes not fully bound
	err := mockedContext.AssumePod(pod1UID, fakeNodeName)
	assert.NilError(t, err, "failed to assume pod")

	app := NewApplication(appID, queue, testUser, testGroups, map[string]string{},
		apiProvider.GetAPIs().SchedulerAPI)
	task := NewTask(pod1UID, app, mockedContext, newBindTestPod(podName1, pod1UID))
	task.sm.SetState(TaskStates().Scheduling)

	err = task.handle(NewAllocateTaskEvent(app.applicationID, task.taskID, pod1UID, fakeNodeName))
	assert.NilError(t, err, "failed to handle AllocateTask event")

	err = utils.WaitForCondition(func() bool {
		return task.GetTaskState() == TaskStates().Scheduling && rollbackSent.Load()
	}, 10*time.Millisecond, 3*time.Second)
	assert.NilError(t, err, "task should be moved back to Scheduling without retrying for binding volumes error")
	assert.Equal(t, int32(1), binder.GetBindCount(), "bindPodVolumes should only be called once when error starts with 'binding volumes:'")
	assert.Equal(t, "", task.GetAllocationKey(), "allocationKey should be cleared after rollback")
	assert.Equal(t, "", task.GetNodeName(), "nodeName should be cleared after rollback")
	assert.Assert(t, rollbackSent.Load(), "SCHEDULING_FAILED_ON_RM release request should be sent")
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
