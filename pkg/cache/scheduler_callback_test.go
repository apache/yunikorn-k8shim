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
	ctx "context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gotest.tools/v3/assert"
	v1 "k8s.io/api/core/v1"
	apis "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sEvents "k8s.io/client-go/tools/events"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	"github.com/apache/yunikorn-k8shim/pkg/client"
	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
	"github.com/apache/yunikorn-k8shim/pkg/common/events"
	"github.com/apache/yunikorn-k8shim/pkg/common/test"
	"github.com/apache/yunikorn-k8shim/pkg/common/utils"
	"github.com/apache/yunikorn-k8shim/pkg/dispatcher"
	"github.com/apache/yunikorn-k8shim/pkg/plugin/predicates"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

func TestUpdateAllocation_NewTask(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	err := callback.UpdateAllocation(&si.AllocationResponse{
		New: []*si.Allocation{
			{
				ApplicationID: appID,
				AllocationKey: taskUID1,
				NodeID:        fakeNodeName,
			},
		},
	})
	assert.NilError(t, err, "error updating allocation")
	assert.Assert(t, context.schedulerCache.IsAssumedPod(taskUID1))
	task := context.getTask(appID, taskUID1)
	err = utils.WaitForCondition(func() bool {
		return task.GetTaskState() == TaskStates().Bound
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "task has not transitioned to Bound state")
}

func TestUpdateAllocation_NewTask_TaskNotFound(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	var taskCompleted atomic.Bool
	dispatcher.RegisterEventHandler("testTaskCompleteHandler", dispatcher.EventTypeTask, func(obj interface{}) {
		if event, ok := obj.(events.TaskEvent); ok &&
			event.GetApplicationID() == appID && event.GetTaskID() == taskUID1 &&
			event.GetEvent() == CompleteTask.String() {
			taskCompleted.Store(true)
		}
	})
	pod := context.getTask(appID, taskUID1).pod
	context.RemoveTask(appID, taskUID1)
	context.DeletePod(pod)

	err := callback.UpdateAllocation(&si.AllocationResponse{
		New: []*si.Allocation{
			{
				ApplicationID: appID,
				AllocationKey: taskUID1,
				NodeID:        fakeNodeName,
			},
		},
	})
	assert.NilError(t, err, "error updating allocation")
	// DeletePod queues CompleteTask even though the task has already been removed.
	// Consume it before stopping the dispatcher so it cannot reach the next test.
	err = utils.WaitForCondition(taskCompleted.Load, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "CompleteTask was not handled before stopping the dispatcher")
}

func TestUpdateAllocation_NewTask_AssumePodFails(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	binder := test.NewVolumeBinderMock()
	const errMsg = "error assuming pod volumes"
	binder.SetAssumePodVolumesError(errMsg)
	setVolumeBinder(context, binder)

	var rollbackSent atomic.Bool
	//nolint:errcheck
	context.apiProvider.(*client.MockedAPIProvider).MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		if request.Releases != nil {
			for _, rel := range request.Releases.AllocationsToRelease {
				if rel.TerminationType == si.TerminationType_SCHEDULING_FAILED_ON_RM {
					rollbackSent.Store(true)
				}
			}
		}
		return nil
	})

	err := callback.UpdateAllocation(&si.AllocationResponse{
		New: []*si.Allocation{
			{
				ApplicationID: appID,
				AllocationKey: taskUID1,
				NodeID:        fakeNodeName,
			},
		},
	})
	assert.NilError(t, err, "error updating allocation")
	assert.Assert(t, !context.schedulerCache.IsAssumedPod(taskUID1))
	assert.Assert(t, rollbackSent.Load(), "rollback release was not sent to scheduler")
	task := context.getTask(appID, taskUID1)
	assert.Equal(t, "", task.GetAllocationKey(), "allocation key should be cleared after rollback")
	assert.Equal(t, TaskStates().Scheduling, task.GetTaskState(), "task should remain in Scheduling state")
}

func TestUpdateAllocation_PlaceholderTask_AssumePodFails(t *testing.T) {
	callback, context := initCallbackTest(t, false, true)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	binder := test.NewVolumeBinderMock()
	const errMsg = "error assuming pod volumes"
	binder.SetAssumePodVolumesError(errMsg)
	setVolumeBinder(context, binder)
	NewPlaceholderManager(context.apiProvider.GetAPIs())
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())

	err := callback.UpdateAllocation(&si.AllocationResponse{
		New: []*si.Allocation{
			{
				ApplicationID: appID,
				AllocationKey: taskUID1,
				NodeID:        fakeNodeName,
			},
		},
	})
	assert.ErrorContains(t, err, "placeholder task does not have volume bindings, AssumePod failed", "error should contain placeholder context")
	assert.ErrorContains(t, err, errMsg, "error should wrap the original AssumePod error")
	assert.Assert(t, !context.schedulerCache.IsAssumedPod(taskUID1))
	task := context.getTask(appID, taskUID1)
	err = utils.WaitForCondition(func() bool {
		return task.GetTaskState() == TaskStates().Failed
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "placeholder task has not transitioned to Failed state")
	// FailWithEvent emits a Warning/"AssumePodError" event; afterTaskFail emits a Normal/"TaskFailed" event.
	err = utils.WaitForCondition(func() bool {
		return len(recorder.Events) == 2
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "expected two K8s events to be recorded, got %d", len(recorder.Events))
	assumePodErrorFound := false
	for range 2 {
		event := <-recorder.Events
		if strings.Contains(event, "AssumePodError") {
			assumePodErrorFound = true
		}
	}
	assert.Assert(t, assumePodErrorFound, "no event with reason 'AssumePodError' was recorded")
}

// TestUpdateAllocation_ContextCanceled_ProcessesRemainingBatch verifies that a
// canceled stopCtx aborts AssumePod retries without dropping the rest of the
// response.New batch or rolling back the already-canceled allocation.
func TestUpdateAllocation_ContextCanceled_ProcessesRemainingBatch(t *testing.T) {
	_, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	// register a second task under the same app so a single UpdateAllocation
	// batch can carry two `New` allocations; mirrors initCallbackTest's own
	// pod-construction pattern for taskUID1 (Annotations-based app ID, no
	// Spec.NodeName so it is unassigned and must go through AssumePod).
	pod2 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "yunikorn-test-00002",
			UID:  taskUID2,
			Annotations: map[string]string{
				constants.AnnotationApplicationID: appID,
			},
		},
		Spec: v1.PodSpec{SchedulerName: "yunikorn"},
	}
	context.AddPod(pod2)
	task2 := context.getTask(appID, taskUID2)
	assert.Assert(t, task2 != nil)
	task2.sm.SetState(TaskStates().Scheduling)

	// swap in a callback whose stopCtx is already canceled, simulating
	// KubernetesShim.Stop() having already run before this batch arrives.
	cancelCtx, cancel := ctx.WithCancel(ctx.Background())
	cancel()
	callback := NewAsyncRMCallback(context, cancelCtx)

	task1 := context.getTask(appID, taskUID1)
	err := callback.UpdateAllocation(&si.AllocationResponse{
		New: []*si.Allocation{
			{ApplicationID: appID, AllocationKey: taskUID1, NodeID: fakeNodeName},
			{ApplicationID: appID, AllocationKey: taskUID2, NodeID: fakeNodeName},
		},
	})
	assert.NilError(t, err, "a canceled-context batch must not surface an error to the RM proxy")
	assert.Assert(t, !context.schedulerCache.IsAssumedPod(taskUID1))
	assert.Assert(t, !context.schedulerCache.IsAssumedPod(taskUID2))
	// setAllocationKey runs unconditionally as the first step of each loop
	// iteration, before the retry/cancellation logic; task2 only has it set
	// if the loop actually reached the second allocation.
	assert.Equal(t, taskUID2, task2.GetAllocationKey(), "second allocation in the batch must still be reached after the first hits a canceled context")
	assert.Equal(t, TaskStates().Scheduling, task1.GetTaskState(), "canceled allocation must not be rolled back")
	assert.Equal(t, TaskStates().Scheduling, task2.GetTaskState(), "canceled allocation must not be rolled back")
}

func TestUpdateAllocation_NewTask_PodAlreadyAssigned(t *testing.T) {
	callback, context := initCallbackTest(t, true, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	err := callback.UpdateAllocation(&si.AllocationResponse{
		New: []*si.Allocation{
			{
				ApplicationID: appID,
				AllocationKey: taskUID1,
				NodeID:        fakeNodeName,
			},
		},
	})
	assert.NilError(t, err, "error updating allocation")
	assert.Assert(t, context.schedulerCache.IsAssumedPod(taskUID1))
	task := context.getTask(appID, taskUID1)
	assert.Equal(t, TaskStates().Bound, task.GetTaskState())
	assert.Equal(t, fakeNodeName, task.nodeName)
	assert.Equal(t, TaskSchedAllocated, task.schedulingState)
}

func TestUpdateAllocation_AllocationRejected(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	err := callback.UpdateAllocation(&si.AllocationResponse{
		RejectedAllocations: []*si.RejectedAllocation{
			{
				ApplicationID: appID,
				AllocationKey: taskUID1,
			},
		},
	})
	assert.NilError(t, err, "error updating allocation")
	task := context.getTask(appID, taskUID1)
	err = utils.WaitForCondition(func() bool {
		return task.GetTaskState() == TaskStates().Failed
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "task has not transitioned to Failed state")
}

func TestUpdateAllocation_AllocationReleased(t *testing.T) {
	// release allocation where terminationType != TerminationType_STOPPED_BY_RM
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	err := context.AssumePod(taskUID1, fakeNodeName)
	assert.NilError(t, err, "could not assume pod")
	app := context.getApplication(appID)
	assert.Assert(t, app != nil)
	app.sm.SetState(ApplicationStates().Running)
	var deleteCalled atomic.Bool
	context.apiProvider.(*client.MockedAPIProvider).MockDeleteFn(func(pod *v1.Pod) error { //nolint:errcheck
		deleteCalled.Store(true)
		return nil
	})
	task := context.getTask(appID, taskUID1)
	task.allocationKey = taskUID1

	err = callback.UpdateAllocation(&si.AllocationResponse{
		Released: []*si.AllocationRelease{
			{
				ApplicationID:   appID,
				AllocationKey:   taskUID1,
				TerminationType: si.TerminationType_PREEMPTED_BY_SCHEDULER,
			},
		},
	})
	assert.NilError(t, err, "error updating allocation")
	assert.Assert(t, !context.schedulerCache.IsAssumedPod(taskUID1))
	err = utils.WaitForCondition(deleteCalled.Load, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "pod has not been deleted")
}

func TestUpdateAllocation_AllocationReleased_StoppedByRM(t *testing.T) {
	// release allocation where terminationType == TerminationType_STOPPED_BY_RM
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	err := context.AssumePod(taskUID1, fakeNodeName)
	assert.NilError(t, err, "could not assume pod")
	app := context.getApplication(appID)
	assert.Assert(t, app != nil)
	app.sm.SetState(ApplicationStates().Running)
	var deleteCalled atomic.Bool
	context.apiProvider.(*client.MockedAPIProvider).MockDeleteFn(func(pod *v1.Pod) error { //nolint:errcheck
		deleteCalled.Store(true)
		return nil
	})

	err = callback.UpdateAllocation(&si.AllocationResponse{
		Released: []*si.AllocationRelease{
			{
				ApplicationID:   appID,
				AllocationKey:   taskUID1,
				TerminationType: si.TerminationType_STOPPED_BY_RM,
			},
		},
	})
	assert.NilError(t, err, "error updating allocation")
	assert.Assert(t, !context.schedulerCache.IsAssumedPod(taskUID1))
	err = utils.WaitForCondition(deleteCalled.Load, 10*time.Millisecond, 500*time.Millisecond)
	assert.Error(t, err, "timeout waiting for condition") // pod is not expected to be deleted
}

func TestUpdateAllocation_ForeignAllocationReleased_Preempted(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())

	const foreignUID = "foreign-pod-uid-001"
	fPod := &v1.Pod{
		TypeMeta: apis.TypeMeta{Kind: "Pod", APIVersion: "v1"},
		ObjectMeta: apis.ObjectMeta{
			Name:      "foreign-pod-001",
			Namespace: "default",
			UID:       foreignUID,
		},
		Spec: v1.PodSpec{
			SchedulerName: v1.DefaultSchedulerName,
			NodeName:      fakeNodeName,
		},
		Status: v1.PodStatus{Phase: v1.PodRunning},
	}
	context.AddPod(fPod)
	assert.Assert(t, context.schedulerCache.GetPod(foreignUID) != nil)

	var deletedPod atomic.Pointer[v1.Pod]
	context.apiProvider.(*client.MockedAPIProvider).MockDeleteFn(func(pod *v1.Pod) error { //nolint:errcheck
		deletedPod.Store(pod)
		return nil
	})

	err := callback.UpdateAllocation(&si.AllocationResponse{
		Released: []*si.AllocationRelease{
			{
				ApplicationID:   "",
				AllocationKey:   foreignUID,
				TerminationType: si.TerminationType_PREEMPTED_BY_SCHEDULER,
				Message:         "preempting foreign allocation",
			},
		},
	})
	assert.NilError(t, err)
	err = utils.WaitForCondition(func() bool {
		p := deletedPod.Load()
		return p != nil && p.Name == "foreign-pod-001"
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "expected foreign pod to be deleted on PREEMPTED_BY_SCHEDULER")
	assert.Assert(t, context.schedulerCache.GetPod(foreignUID) != nil, "foreign pod must stay in schedulerCache until informer confirms deletion")

	err = utils.WaitForCondition(func() bool {
		return len(recorder.Events) == 1
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "expected Preempted K8s event")
	ev := <-recorder.Events
	assert.Assert(t, strings.Contains(ev, "Preempted"), "expected Preempted event, got: %s", ev)
}

func TestUpdateAllocation_ForeignAllocationReleased_NonPreemptedIgnored(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	const foreignUID = "foreign-pod-uid-002"
	fPod := &v1.Pod{
		TypeMeta: apis.TypeMeta{Kind: "Pod", APIVersion: "v1"},
		ObjectMeta: apis.ObjectMeta{
			Name:      "foreign-pod-002",
			Namespace: "default",
			UID:       foreignUID,
		},
		Spec: v1.PodSpec{
			SchedulerName: v1.DefaultSchedulerName,
			NodeName:      fakeNodeName,
		},
		Status: v1.PodStatus{Phase: v1.PodRunning},
	}
	context.AddPod(fPod)

	var deleteCalled atomic.Bool
	context.apiProvider.(*client.MockedAPIProvider).MockDeleteFn(func(_ *v1.Pod) error { //nolint:errcheck
		deleteCalled.Store(true)
		return nil
	})

	err := callback.UpdateAllocation(&si.AllocationResponse{
		Released: []*si.AllocationRelease{
			{
				ApplicationID:   "",
				AllocationKey:   foreignUID,
				TerminationType: si.TerminationType_STOPPED_BY_RM,
			},
			{
				ApplicationID:   "",
				AllocationKey:   foreignUID,
				TerminationType: si.TerminationType_UNKNOWN_TERMINATION_TYPE,
			},
		},
	})
	assert.NilError(t, err)
	time.Sleep(100 * time.Millisecond)
	assert.Assert(t, !deleteCalled.Load(), "non-preempted foreign release must not delete the pod")
	assert.Assert(t, context.schedulerCache.GetPod(foreignUID) != nil)
}

func TestUpdateApplication_Accepted(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	app := context.getApplication(appID)
	app.sm.SetState(ApplicationStates().Submitted)

	err := callback.UpdateApplication(&si.ApplicationResponse{
		Accepted: []*si.AcceptedApplication{
			{
				ApplicationID: appID,
			},
		},
	})
	assert.NilError(t, err, "error updating application")
	err = utils.WaitForCondition(func() bool {
		return app.sm.Current() == ApplicationStates().Accepted
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "application has not transitioned to Accepted state")
}

func TestUpdateApplication_Rejected(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	app := context.getApplication(appID)
	app.sm.SetState(ApplicationStates().Submitted)
	NewPlaceholderManager(context.apiProvider.GetAPIs())
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())

	err := callback.UpdateApplication(&si.ApplicationResponse{
		Rejected: []*si.RejectedApplication{
			{
				ApplicationID: appID,
				Reason:        "test failure",
			},
		},
	})
	assert.NilError(t, err, "error updating application")
	err = utils.WaitForCondition(func() bool {
		return app.sm.Current() == ApplicationStates().Failed
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "application has not transitioned to Failed state")
	err = utils.WaitForCondition(func() bool {
		return len(recorder.Events) == 1
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "expected one K8s event to be recorded, got %d", len(recorder.Events))
	event := <-recorder.Events
	assert.Assert(t, strings.Contains(event, "test failure"), "event does not contain 'test failure': %s", event)
}

func TestUpdateApplication_Completed(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	context.getTask(appID, taskUID1).sm.SetState(TaskStates().Completed)

	err := callback.UpdateApplication(&si.ApplicationResponse{
		Updated: []*si.UpdatedApplication{
			{
				ApplicationID: appID,
				State:         ApplicationStates().Completed,
			},
		},
	})
	assert.NilError(t, err, "error updating application")
	assert.Assert(t, context.getApplication(appID) == nil, "application was not removed")
}

func TestUpdateApplication_Completed_ActiveTasks(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	err := callback.UpdateApplication(&si.ApplicationResponse{
		Updated: []*si.UpdatedApplication{
			{
				ApplicationID: appID,
				State:         ApplicationStates().Completed,
			},
		},
	})
	assert.NilError(t, err, "error updating application")
	assert.Assert(t, context.getApplication(appID) != nil, "application with active tasks should not be removed")
}

func TestUpdateApplication_Resuming_AppReserving(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	app := context.getApplication(appID)
	app.sm.SetState(ApplicationStates().Reserving)

	err := callback.UpdateApplication(&si.ApplicationResponse{
		Updated: []*si.UpdatedApplication{
			{
				ApplicationID: appID,
				State:         ApplicationStates().Resuming,
			},
		},
	})
	assert.NilError(t, err, "error updating application")
	err = utils.WaitForCondition(func() bool {
		return app.sm.Current() == ApplicationStates().Resuming
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "application has not transitioned to Resuming state")
}

func TestUpdateApplication_Resuming_AppNotReserving(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	app := context.getApplication(appID)
	app.sm.SetState(ApplicationStates().Submitted) // not in Reserving - nothing should happen

	err := callback.UpdateApplication(&si.ApplicationResponse{
		Updated: []*si.UpdatedApplication{
			{
				ApplicationID: appID,
				State:         ApplicationStates().Resuming,
			},
		},
	})
	assert.NilError(t, err, "error updating application")
	time.Sleep(time.Second) // wait and make sure that the app is still submitted
	assert.Equal(t, ApplicationStates().Submitted, app.GetApplicationState(), "application state has been changed unexpectedly")
}

func TestUpdateApplication_Resuming_AppNotFound(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	app := context.getApplication(appID)
	app.sm.SetState(ApplicationStates().Reserving)

	err := callback.UpdateApplication(&si.ApplicationResponse{
		Updated: []*si.UpdatedApplication{
			{
				ApplicationID: "nonExisting",
				State:         ApplicationStates().Resuming,
			},
		},
	})
	assert.NilError(t, err, "error updating application")
}

func TestUpdateApplication_Failing(t *testing.T) {
	testUpdateApplicationFailure(t, ApplicationStates().Failing)
}

func TestUpdateApplication_Failed(t *testing.T) {
	testUpdateApplicationFailure(t, ApplicationStates().Failed)
}

func testUpdateApplicationFailure(t *testing.T, state string) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	app := context.getApplication(appID)
	app.sm.SetState(ApplicationStates().Running)
	NewPlaceholderManager(context.apiProvider.GetAPIs())
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())

	err := callback.UpdateApplication(&si.ApplicationResponse{
		Updated: []*si.UpdatedApplication{
			{
				ApplicationID: appID,
				State:         state,
				Message:       "test failure",
			},
		},
	})
	assert.NilError(t, err, "error updating application")
	err = utils.WaitForCondition(func() bool {
		return app.sm.Current() == ApplicationStates().Failing
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "application has not transitioned to %s state", state)
	err = utils.WaitForCondition(func() bool {
		return len(recorder.Events) == 1
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "expected one K8s event to be recorded, got %d", len(recorder.Events))
	event := <-recorder.Events
	assert.Assert(t, strings.Contains(event, "test failure"), "event does not contain 'test failure': %s", event)
}

func TestUpdateNode_Accepted(t *testing.T) {
	testUpdateNode(t, "NodeAccepted", &si.NodeResponse{
		Accepted: []*si.AcceptedNode{
			{
				NodeID: "testNode",
			},
		},
	})
}

func TestUpdateNode_Rejected(t *testing.T) {
	testUpdateNode(t, "NodeRejected", &si.NodeResponse{
		Rejected: []*si.RejectedNode{
			{
				NodeID: "testNode",
			},
		},
	})
}

func testUpdateNode(t *testing.T, expectedEvent string, response *si.NodeResponse) {
	callback, _ := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	var nodeName atomic.Value
	dispatcher.RegisterEventHandler("testNodeHandler", dispatcher.EventTypeNode, func(event any) {
		nodeEvent := event.(CachedSchedulerNodeEvent) //nolint:errcheck
		if nodeEvent.GetEvent() == expectedEvent {
			nodeName.Store(nodeEvent.GetNodeID())
		}
	})

	err := callback.UpdateNode(response)
	assert.NilError(t, err, "error updating node")
	err = utils.WaitForCondition(func() bool {
		if val, ok := nodeName.Load().(string); ok {
			return val == "testNode"
		}
		return false
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err)
}

func TestPredicatesPreFilter(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	context.predManager = NewMockPredicateManager(false, false, false, false, false)

	// pod not found
	predicatesResults := callback.PreFilterPredicates(&si.PreFilterPredicatesArgs{AllocationKey: "unknown", Allocate: true})
	assert.Equal(t, predicatesResults.GetSuccess(), false)
	assert.Equal(t, len(predicatesResults.GetFeasibleNodes()), 0)
	assert.Equal(t, predicatesResults.GetErrorMessage(), "predicates were not run because pod was not found in cache")
	assert.Assert(t, callback.context.schedulerCache.GetCycleState(&v1.Pod{ObjectMeta: apis.ObjectMeta{
		Name: "unknown",
		UID:  "unknown",
	},
	}) == nil)

	// pod found
	predicatesResults = callback.PreFilterPredicates(&si.PreFilterPredicatesArgs{AllocationKey: taskUID1, Allocate: true})
	assert.Equal(t, predicatesResults.GetSuccess(), true)
	assert.Equal(t, len(predicatesResults.GetFeasibleNodes()), 0)
	assert.Equal(t, predicatesResults.GetErrorMessage(), "")
	assert.Assert(t, callback.context.schedulerCache.GetCycleState(&v1.Pod{ObjectMeta: apis.ObjectMeta{
		Name: taskUID1,
		UID:  taskUID1,
	},
	}) != nil)

	context.predManager = NewMockPredicateManager(true, false, false, false, false)
	predicatesResults = callback.PreFilterPredicates(&si.PreFilterPredicatesArgs{AllocationKey: taskUID1, Allocate: true})
	assert.Equal(t, predicatesResults.GetSuccess(), false)
	assert.Equal(t, len(predicatesResults.GetFeasibleNodes()), 0)
	assert.Equal(t, predicatesResults.GetErrorMessage(), "fail prefilter")
}

func TestPredicates(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	context.predManager = NewMockPredicateManager(false, false, false, false, false)

	// pod not found
	err := callback.Predicates(&si.PredicatesArgs{AllocationKey: "unknown", NodeID: fakeNodeName, Allocate: true})
	assert.Error(t, err, "predicates were not run because pod was not found in cache")
	assert.Assert(t, callback.context.schedulerCache.GetCycleState(&v1.Pod{ObjectMeta: apis.ObjectMeta{
		Name: "unknown",
		UID:  "unknown",
	},
	}) == nil)

	// pod found, node not found
	err = callback.Predicates(&si.PredicatesArgs{AllocationKey: taskUID1, NodeID: "unknown", Allocate: true})
	assert.Error(t, err, "predicates were not run because node was not found in cache")

	// both pod and node found, cycle state not found
	err = callback.Predicates(&si.PredicatesArgs{AllocationKey: taskUID1, NodeID: fakeNodeName, Allocate: true})
	assert.Error(t, err, "predicates were not run because pod's cycle state was not found in cache")

	// pod, node & cycle state found
	results := callback.PreFilterPredicates(&si.PreFilterPredicatesArgs{AllocationKey: taskUID1, Allocate: true})
	assert.Equal(t, results.GetSuccess(), true)
	assert.Equal(t, len(results.GetFeasibleNodes()), 0)
	assert.Equal(t, results.GetErrorMessage(), "")
	assert.Assert(t, callback.context.schedulerCache.GetCycleState(&v1.Pod{ObjectMeta: apis.ObjectMeta{
		Name: taskUID1,
		UID:  taskUID1,
	},
	}) != nil)
	err = callback.Predicates(&si.PredicatesArgs{AllocationKey: taskUID1, NodeID: fakeNodeName, Allocate: true})
	assert.NilError(t, err)
	assert.Assert(t, callback.context.schedulerCache.GetCycleState(&v1.Pod{ObjectMeta: apis.ObjectMeta{
		Name: taskUID1,
		UID:  taskUID1,
	},
	}) != nil)

	context.predManager = NewMockPredicateManager(false, true, false, false, false)
	err = callback.Predicates(&si.PredicatesArgs{AllocationKey: taskUID1, NodeID: fakeNodeName, Allocate: true})
	assert.ErrorContains(t, err, "fail filter")
}

func TestPreemptionPredicates(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	context.predManager = NewMockPredicateManager(false, false, false, false, false)

	// pod not found
	resp := callback.PreemptionPredicates(&si.PreemptionPredicatesArgs{AllocationKey: "unknown", NodeID: fakeNodeName, StartIndex: 0})
	assert.Assert(t, !resp.GetSuccess(), "response should have failed")
	assert.Assert(t, resp.GetErrorMessage()[ErrorPodNotFound.Error()] == 1, "incorrect plugin error")
	assert.Assert(t, callback.context.schedulerCache.GetCycleState(&v1.Pod{ObjectMeta: apis.ObjectMeta{
		Name: "unknown",
		UID:  "unknown",
	},
	}) == nil)

	// pod found, node not found
	resp = callback.PreemptionPredicates(&si.PreemptionPredicatesArgs{AllocationKey: taskUID1, NodeID: "unknown", StartIndex: 0})
	assert.Assert(t, !resp.GetSuccess(), "response should have failed")
	assert.Assert(t, resp.GetErrorMessage()[ErrorNodeNotFound.Error()] == 1, "incorrect plugin error")

	// both pod and node found, cycle state not found
	resp = callback.PreemptionPredicates(&si.PreemptionPredicatesArgs{AllocationKey: taskUID1, NodeID: fakeNodeName, StartIndex: 0})
	assert.Assert(t, !resp.GetSuccess(), "response should have failed")
	assert.Assert(t, resp.GetErrorMessage()[ErrorCycleStateNotFound.Error()] == 1, "incorrect plugin error")

	// pod, node & cycle state found
	results := callback.PreFilterPredicates(&si.PreFilterPredicatesArgs{AllocationKey: taskUID1, Allocate: true})
	assert.Equal(t, results.GetSuccess(), true)
	assert.Equal(t, len(results.GetFeasibleNodes()), 0)
	assert.Equal(t, results.GetErrorMessage(), "")
	assert.Assert(t, callback.context.schedulerCache.GetCycleState(&v1.Pod{ObjectMeta: apis.ObjectMeta{
		Name: taskUID1,
		UID:  taskUID1,
	},
	}) != nil)
	resp = callback.PreemptionPredicates(&si.PreemptionPredicatesArgs{AllocationKey: taskUID1, NodeID: fakeNodeName, StartIndex: 0, PreemptAllocationKeys: []string{taskUID1}})
	assert.Assert(t, resp.Success, "response should have succeeded")
	assert.Equal(t, int32(0), resp.Index)
	assert.Assert(t, callback.context.schedulerCache.GetCycleState(&v1.Pod{ObjectMeta: apis.ObjectMeta{
		Name: taskUID1,
		UID:  taskUID1,
	},
	}) != nil)

	context.predManager = NewMockPredicateManager(false, false, true, false, false)
	resp = callback.PreemptionPredicates(&si.PreemptionPredicatesArgs{AllocationKey: taskUID1, NodeID: fakeNodeName, StartIndex: 0, PreemptAllocationKeys: []string{taskUID1}})
	assert.Assert(t, !resp.Success, "response should have succeeded")
	assert.Equal(t, int32(-1), resp.Index)
	assert.Equal(t, 1, len(resp.ErrorMessage))
	assert.Equal(t, int32(1), resp.ErrorMessage["fail_preemption_filter"])
}

func TestSendEvent(t *testing.T) {
	callback, _ := initCallbackTest(t, false, false)
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	callback.SendEvent([]*si.EventRecord{
		{
			Type:        si.EventRecord_REQUEST,
			ObjectID:    taskUID1,
			ReferenceID: appID,
			Message:     "request test message",
		},
		{
			Type:              si.EventRecord_NODE,
			EventChangeType:   si.EventRecord_ADD,
			EventChangeDetail: si.EventRecord_DETAILS_NONE,
			ObjectID:          fakeNodeName,
			Message:           "node test message",
		},
	})

	assert.Equal(t, 2, len(recorder.Events))
	event := <-recorder.Events
	assert.Assert(t, strings.Contains(event, "request test message"), "event does not contain 'request test message': %s", event)
	event = <-recorder.Events
	assert.Assert(t, strings.Contains(event, "node test message"), "event does not contain 'node test message': %s", event)
}

func TestUpdateContainerSchedulingState(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	callback.UpdateContainerSchedulingState(&si.UpdateContainerSchedulingStateRequest{
		State:         si.UpdateContainerSchedulingStateRequest_FAILED,
		ApplicationID: appID,
		AllocationKey: taskUID1,
	})

	task := context.getTask(appID, taskUID1)
	assert.Equal(t, TaskSchedFailed, task.GetTaskSchedulingState())
}

func TestUpdateContainerSchedulingStatePassesStopCtx(t *testing.T) {
	for _, state := range []si.UpdateContainerSchedulingStateRequest_SchedulingState{
		si.UpdateContainerSchedulingStateRequest_SKIPPED,
		si.UpdateContainerSchedulingStateRequest_FAILED,
	} {
		t.Run(state.String(), func(t *testing.T) {
			_, context := initCallbackTest(t, false, false)
			defer dispatcher.UnregisterAllEventHandlers()
			defer dispatcher.Stop()

			cancelCtx, cancel := ctx.WithCancel(ctx.Background())
			cancel()
			callback := NewAsyncRMCallback(context, cancelCtx)

			var updateCtx ctx.Context
			apiProvider, ok := context.apiProvider.(*client.MockedAPIProvider)
			assert.Assert(t, ok)
			apiProvider.MockUpdateStatusFn(func(c ctx.Context, pod *v1.Pod) (*v1.Pod, error) {
				updateCtx = c
				return pod, c.Err()
			})
			context.getTask(appID, taskUID1).sm.SetState(TaskStates().Scheduling)

			callback.UpdateContainerSchedulingState(&si.UpdateContainerSchedulingStateRequest{
				State:         state,
				ApplicationID: appID,
				AllocationKey: taskUID1,
			})

			assert.Assert(t, updateCtx != nil, "pod status update was not attempted")
			assert.ErrorIs(t, updateCtx.Err(), ctx.Canceled)
		})
	}
}

func TestCallbackGetStateDump(t *testing.T) {
	callback, _ := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	stateDumpStr, err := callback.GetStateDump()
	assert.NilError(t, err, "unable to get state dump")
	stateDump := make(map[string]any)
	err = json.Unmarshal([]byte(stateDumpStr), &stateDump)
	assert.NilError(t, err)
	assert.Assert(t, stateDump["cache"] != nil, "no 'cache' entry in the state dump")
}

var _ predicates.PredicateManager = &mockPredicateManager{}

type mockPredicateManager struct {
	failPreFilter        bool
	failFilter           bool
	failPreemptionFilter bool
	failReserve          bool
	failPreBind          bool
	reserveFn            func(pod *v1.Pod, cycleState *framework.CycleState, nodeName string)
	preBindFn            func(pod *v1.Pod, cycleState *framework.CycleState, nodeName string)
	unreserveFn          func(pod *v1.Pod, cycleState *framework.CycleState, nodeName string)
}

func NewMockPredicateManager(failPreFilter, failFilter, failPreemptionFilter, failReserve bool, failPreBind bool) *mockPredicateManager {
	return &mockPredicateManager{
		failPreFilter:        failPreFilter,
		failFilter:           failFilter,
		failPreemptionFilter: failPreemptionFilter,
		failReserve:          failReserve,
		failPreBind:          failPreBind,
	}
}

func (m *mockPredicateManager) PreFilter(_ *v1.Pod, _ bool) (map[string]*si.Empty, *framework.CycleState, error) {
	if m.failPreFilter {
		return make(map[string]*si.Empty), nil, errors.New("fail prefilter")
	}
	return map[string]*si.Empty{}, framework.NewCycleState(), nil
}

func (m *mockPredicateManager) Filter(_ *v1.Pod, _ *framework.NodeInfo, _ *framework.CycleState, _ bool) error {
	if m.failFilter {
		return errors.New("fail filter")
	}
	return nil
}
func (m *mockPredicateManager) Reserve(pod *v1.Pod, cycleState *framework.CycleState, nodeName string) error {
	if m.reserveFn != nil {
		m.reserveFn(pod, cycleState, nodeName)
	}
	if m.failReserve {
		return errors.New("fail reserve")
	}
	return nil
}

func (m *mockPredicateManager) PreBind(pod *v1.Pod, cycleState *framework.CycleState, nodeName string) error {
	if m.preBindFn != nil {
		m.preBindFn(pod, cycleState, nodeName)
	}
	if m.failPreBind {
		return errors.New("fail preBind")
	}
	return nil
}

func (m *mockPredicateManager) Unreserve(pod *v1.Pod, cycleState *framework.CycleState, nodeName string) {
	if m.unreserveFn != nil {
		m.unreserveFn(pod, cycleState, nodeName)
	}
}

func (m *mockPredicateManager) PreemptionFilter(_ *v1.Pod, _ *framework.NodeInfo, _ *framework.CycleState, _ []*v1.Pod, _ int) (int, map[string]int32) {
	if m.failPreemptionFilter {
		err := map[string]int32{}
		err["fail_preemption_filter"]++
		return -1, err
	}
	return 0, nil
}

func initCallbackTest(t *testing.T, podAssigned, placeholder bool) (*AsyncRMCallback, *Context) {
	context, apiProvider := initContextAndAPIProviderForTest()
	dispatcher.Start()
	dispatcher.RegisterEventHandler("TestAppHandler", dispatcher.EventTypeApp, context.ApplicationEventHandler())
	dispatcher.RegisterEventHandler("TestTaskHandler", dispatcher.EventTypeTask, context.TaskEventHandler())
	callback := NewAsyncRMCallback(context, t.Context())
	apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
		for _, node := range request.Nodes {
			dispatcher.Dispatch(CachedSchedulerNodeEvent{
				NodeID: node.NodeID,
				Event:  NodeAccepted,
			})
		}
		return nil
	})
	node1 := v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      fakeNodeName,
			Namespace: "default",
			UID:       "uid_0001",
		},
	}
	context.addNode(&node1)
	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "yunikorn-test-00001",
			UID:  taskUID1,
			Annotations: map[string]string{
				constants.AnnotationApplicationID: appID,
			},
		},
		Spec: v1.PodSpec{SchedulerName: "yunikorn"},
	}
	if podAssigned {
		pod.Spec.NodeName = fakeNodeName
	}
	if placeholder {
		pod.Annotations[constants.AnnotationPlaceholderFlag] = constants.True
		pod.Annotations[constants.AnnotationTaskGroupName] = "test-group-1"
		pod.OwnerReferences = getOwnerReference(&v1.Pod{ObjectMeta: apis.ObjectMeta{Name: "originator", UID: "originator-uid"}})
	}
	context.AddPod(pod)
	task := context.getTask(appID, taskUID1)
	assert.Assert(t, task != nil)
	task.sm.SetState(TaskStates().Scheduling)

	return callback, context
}
