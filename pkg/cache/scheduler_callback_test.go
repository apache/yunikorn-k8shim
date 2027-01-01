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
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gotest.tools/v3/assert"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	apis "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sEvents "k8s.io/client-go/tools/events"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	"github.com/apache/yunikorn-k8shim/pkg/cache/external"
	"github.com/apache/yunikorn-k8shim/pkg/client"
	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
	"github.com/apache/yunikorn-k8shim/pkg/common/events"
	"github.com/apache/yunikorn-k8shim/pkg/common/test"
	"github.com/apache/yunikorn-k8shim/pkg/common/utils"
	"github.com/apache/yunikorn-k8shim/pkg/dispatcher"
	"github.com/apache/yunikorn-k8shim/pkg/plugin/predicates"
	siCommon "github.com/apache/yunikorn-scheduler-interface/lib/go/common"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

func TestUpdateAllocation_NewTask(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	provider, ok := context.apiProvider.(*client.MockedAPIProvider)
	assert.Assert(t, ok)
	provider.MockBindFn(func(_ *v1.Pod, _ string) error {
		assert.Check(t, context.schedulerCache.IsAssumedPod(taskUID1))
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
	task := context.getTask(appID, taskUID1)
	err = utils.WaitForCondition(func() bool {
		return task.GetTaskState() == TaskStates().Bound
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "task has not transitioned to Bound state")
	assert.Assert(t, !context.schedulerCache.IsAssumedPod(taskUID1))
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
	assert.Assert(t, !context.schedulerCache.IsAssumedPod(taskUID1))
	task := context.getTask(appID, taskUID1)
	assert.Equal(t, TaskStates().Bound, task.GetTaskState())
	assert.Equal(t, fakeNodeName, task.nodeName)
	assert.Equal(t, TaskSchedAllocated, task.schedulingState)
}

// captureRestoration records the first allocation and fails the test on a duplicate.
func captureRestoration(t *testing.T, context *Context) (*client.MockedAPIProvider, func() *si.Allocation) {
	t.Helper()
	provider, ok := context.apiProvider.(*client.MockedAPIProvider)
	assert.Assert(t, ok)
	var restored atomic.Pointer[si.Allocation]
	provider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		for _, alloc := range request.Allocations {
			assert.Check(t, restored.CompareAndSwap(nil, alloc), "allocation restored twice")
		}
		return nil
	})
	return provider, restored.Load
}

func TestRestoreBoundPodBeforeInformerUpdate(t *testing.T) {
	for name, assigned := range map[string]bool{"NewBinding": false, "ExistingBinding": true} {
		t.Run(name, func(t *testing.T) {
			callback, context := initCallbackTest(t, assigned, false)
			defer dispatcher.UnregisterAllEventHandlers()
			defer dispatcher.Stop()

			task := context.getTask(appID, taskUID1)
			pod := task.GetTaskPod()
			node := context.schedulerCache.GetNode(fakeNodeName).Node()
			alloc := &si.Allocation{ApplicationID: appID, AllocationKey: taskUID1, NodeID: fakeNodeName}
			assert.NilError(t, callback.UpdateAllocation(&si.AllocationResponse{New: []*si.Allocation{alloc}}))
			assert.NilError(t, utils.WaitForCondition(func() bool {
				return task.GetTaskState() == TaskStates().Bound
			}, 10*time.Millisecond, time.Second))

			// The node disappears after binding, before the next pod update.
			_, restored := captureRestoration(t, context)
			if !assigned {
				// An update accepted by the task before Bind returned can reach
				// the cache after the binding was confirmed.
				context.schedulerCache.UpdatePod(pod)
				assert.Equal(t, context.schedulerCache.GetPod(taskUID1).Spec.NodeName, fakeNodeName)
				assert.Equal(t, pod.Spec.NodeName, "")
			}
			context.deleteNode(node)
			if !assigned {
				// A pending update queued before the bind must not undo it.
				context.UpdatePod(pod, pod.DeepCopy())
			}
			context.addNode(node)
			got := restored()
			assert.Assert(t, got != nil, "allocation was not restored on registration")
			assert.Equal(t, got.AllocationKey, taskUID1)
			assert.Equal(t, got.NodeID, fakeNodeName)

			// Replaying the delayed notification must not restore a second allocation.
			running := pod.DeepCopy()
			running.Spec.NodeName = fakeNodeName
			running.Status.Phase = v1.PodRunning
			context.UpdatePod(pod, running)
			context.UpdatePod(running, running.DeepCopy())
		})
	}
}

func TestBindDuringNodeRegistration(t *testing.T) {
	callback, context := initCallbackTest(t, false, false)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	provider, restored := captureRestoration(t, context)
	task := context.getTask(appID, taskUID1)
	pod := task.GetTaskPod()
	node := context.schedulerCache.GetNode(fakeNodeName).Node()

	// Hold the bind response until the replacement node is waiting for acceptance.
	binding, registering := make(chan struct{}), make(chan struct{})
	wait := func(signal <-chan struct{}, step string) error {
		select {
		case <-signal:
			return nil
		case <-time.After(5 * time.Second):
			return fmt.Errorf("timed out waiting for %s", step)
		}
	}
	provider.MockBindFn(func(*v1.Pod, string) error {
		close(binding)
		assert.Check(t, wait(registering, "node registration"))
		return nil
	})
	provider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
		switch request.Nodes[0].Action {
		case si.NodeInfo_CREATE_DRAIN:
			close(registering)
		case si.NodeInfo_DRAIN_TO_SCHEDULABLE:
			assert.Check(t, restored() != nil, "node enabled before restoring the allocation")
		}
		return nil
	})
	alloc := &si.Allocation{ApplicationID: appID, AllocationKey: taskUID1, NodeID: fakeNodeName}
	assert.NilError(t, callback.UpdateAllocation(&si.AllocationResponse{New: []*si.Allocation{alloc}}))
	assert.NilError(t, wait(binding, "bind"))
	context.deleteNode(node)
	done := make(chan struct{})
	go func() {
		defer close(done)
		context.addNode(node)
	}()

	err := utils.WaitForCondition(func() bool {
		return task.GetTaskState() == TaskStates().Bound
	}, 10*time.Millisecond, 5*time.Second)
	// Always release registration, even if binding timed out holding the task lock.
	if assert.Check(t, err, "task did not reach Bound") {
		update := pod.DeepCopy()
		update.Spec.NodeName = fakeNodeName
		update.Spec.Containers = []v1.Container{{Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("375m")},
		}}}
		context.UpdatePod(pod, update)
	}
	before := restored()
	dispatcher.Dispatch(CachedSchedulerNodeEvent{NodeID: fakeNodeName, Event: NodeAccepted})
	assert.NilError(t, wait(done, "node acceptance"))
	assert.Assert(t, before == nil, "allocation sent before registration")
	got := restored()
	assert.Assert(t, got != nil, "allocation was not restored")
	assert.Equal(t, got.AllocationKey, taskUID1)
	assert.Equal(t, got.NodeID, fakeNodeName)
	assert.Equal(t, got.GetResourcePerAlloc().GetResources()[siCommon.CPU].GetValue(), int64(375))
}

func TestUpdateAllocation_NewTask_ReservesDRADevice(t *testing.T) {
	context := newDRAContextForTest(t, nil, "claim-1", "claim-2")
	callback := NewAsyncRMCallback(context, t.Context())
	node := nodeForTest(Host1, "10G", "10")
	node.Status.Allocatable[v1.ResourcePods] = resource.MustParse("10")
	context.schedulerCache.UpdateNode(node)
	for i, uid := range []string{uid1, uid2} {
		pod := newDRATestPod(fmt.Sprintf("dra-pod-%d", i+1), uid)
		pod.Namespace = "default"
		pod.Annotations = map[string]string{constants.AnnotationApplicationID: appID1}
		pod.Spec.SchedulerName = yunikorn
		pod.Spec.ResourceClaims[0].ResourceClaimName = new(fmt.Sprintf("claim-%d", i+1))
		context.AddPod(pod)
		context.getTask(appID1, uid).sm.SetState(TaskStates().Scheduling)
	}
	err := utils.WaitForCondition(func() bool {
		return context.resourceSliceTracker.HasSynced() && context.PreFilter(uid1, true).Success &&
			context.PreFilter(uid2, true).Success
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "slices not synced or PreFilter failed")
	assert.NilError(t, context.IsPodFitNode(uid1, Host1, true), "the device should be free for the first pod")

	err = callback.UpdateAllocation(&si.AllocationResponse{
		New: []*si.Allocation{{ApplicationID: appID1, AllocationKey: uid1, NodeID: Host1}},
	})
	assert.NilError(t, err, "error updating allocation")
	resp := context.PreFilter(uid2, true)
	assert.Assert(t, resp.Success, "PreFilter failed for the second pod: %s", resp.ErrorMessage)
	assert.ErrorContains(t, context.IsPodFitNode(uid2, Host1, true), "cannot allocate all claims",
		"the device should be reserved for the first pod")

	// the first pod is deleted before its bind: the cache drops its cycle state, and leaving Scheduling undoes the Reserve
	task := context.getTask(appID1, uid1)
	context.schedulerCache.RemovePod(task.GetTaskPod())
	assert.NilError(t, task.handle(NewSimpleTaskEvent(appID1, uid1, CompleteTask)), "failed to complete the first task")
	err = utils.WaitForCondition(func() bool {
		return context.PreFilter(uid2, true).Success && context.IsPodFitNode(uid2, Host1, true) == nil
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "the device should be free again for the second pod")
}

// newDRAReserveTest returns a task in the given state whose pod has a DRA claim and a cycle state in the cache.
// The context of the task has a mocked predicate manager.
func newDRAReserveTest(t *testing.T, failReserve bool, state string) (*Task, *mockPredicateManager, *client.MockedAPIProvider) {
	t.Helper()
	apis := client.NewMockedAPIProvider(false)
	cache := external.NewSchedulerCache(apis.GetAPIs())
	cache.UpdateNode(nodeForTest(fakeNodeName, "10G", "10"))
	pod := newDRATestPod("dra-reserve-pod", taskUID1)
	cache.UpdatePod(pod)
	cache.StoreCycleState(pod, framework.NewCycleState())
	pm := NewMockPredicateManager(false, false, false, failReserve, false)
	context, apiProvider := initContextWithMockedPredicateManager(apis, pm, cache)
	context.Stop()
	app := NewApplication(appID1, queueNameA, testUser, testGroups, map[string]string{}, apiProvider.GetAPIs().SchedulerAPI)
	context.applications[appID1] = app
	task := NewTask(taskUID1, app, context, pod)
	app.addTask(task)
	task.sm.SetState(state)
	return task, pm, apiProvider
}

// allocateTaskEvents starts the dispatcher with a handler that counts TaskAllocated events. The returned
// function waits until the events dispatched before it are handled and returns the count.
func allocateTaskEvents(t *testing.T) func() int32 {
	t.Helper()
	var allocated atomic.Int32
	var counting atomic.Bool
	started, marker := make(chan struct{}), make(chan struct{})
	dispatcher.RegisterEventHandler("testTaskHandler", dispatcher.EventTypeTask, func(obj any) {
		if event, ok := obj.(events.TaskEvent); ok {
			switch {
			case event.GetTaskID() == "start":
				counting.Store(true)
				close(started)
			case event.GetTaskID() == "marker":
				close(marker)
			case counting.Load() && event.GetEvent() == TaskAllocated.String():
				allocated.Add(1)
			}
		}
	})
	dispatcher.Start()
	t.Cleanup(func() {
		dispatcher.Stop()
		dispatcher.UnregisterAllEventHandlers()
	})
	// events that an earlier test left in the queue are handled before the start event, so they are not counted
	dispatcher.Dispatch(NewSimpleTaskEvent(appID1, "start", CompleteTask))
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("the dispatcher did not handle the start event")
	}
	return func() int32 {
		// one goroutine handles the events in order, so the marker comes after the earlier events
		dispatcher.Dispatch(NewSimpleTaskEvent(appID1, "marker", CompleteTask))
		select {
		case <-marker:
		case <-time.After(time.Second):
			t.Fatal("the dispatcher did not handle the marker event")
		}
		return allocated.Load()
	}
}

// taskWriteLocked reports whether the task write lock is held. The probe runs on its own goroutine, as go-deadlock
// reports recursive locking. A failed probe makes go-deadlock forget the holder, so a later recursive lock hangs.
func taskWriteLocked(task *Task) bool {
	readable := make(chan bool)
	go func() {
		ok := task.lock.TryRLock()
		if ok {
			task.lock.RUnlock()
		}
		readable <- ok
	}()
	return !<-readable
}

// readAllocationKey reads the allocation key of the task until the returned function is called or the test
// ends, so that the race detector reports a write to it without the task lock.
func readAllocationKey(t *testing.T, task *Task) func() {
	readCtx, cancel := ctx.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for readCtx.Err() == nil {
			_ = task.GetAllocationKey()
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

func TestUpdateAllocation_NewTask_DRAReserve(t *testing.T) {
	states := TaskStates()
	tests := map[string]struct {
		failReserve       bool
		noCycleState      bool
		completeInReserve bool
		shutdown          bool
		state             string
		reserveCalls      int32
		unreserveCalls    int32
		rollback          bool
		reservationKept   bool
		allocateEvents    int32
		finalState        string
	}{
		"reserve succeeds": {state: states.Scheduling, reserveCalls: 1, reservationKept: true, allocateEvents: 1, finalState: states.Scheduling},
		"reserve fails":    {failReserve: true, state: states.Scheduling, reserveCalls: 1, unreserveCalls: 1, rollback: true, finalState: states.Scheduling},
		"task completes before the rollback": {failReserve: true, completeInReserve: true, state: states.Scheduling, reserveCalls: 1,
			unreserveCalls: 1, rollback: true, finalState: states.Completed},
		"no cycle state":       {noCycleState: true, state: states.Scheduling, rollback: true, finalState: states.Scheduling},
		"task left Scheduling": {state: states.Completed, allocateEvents: 1, finalState: states.Completed},
		"shutdown":             {shutdown: true, state: states.Scheduling, finalState: states.Scheduling},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			task, pm, apiProvider := newDRAReserveTest(t, tc.failReserve, tc.state)
			allocateEvents := allocateTaskEvents(t)
			cache, pod := task.context.schedulerCache, task.GetTaskPod()
			cycleState := cache.GetCycleState(pod)
			if tc.noCycleState {
				cache.DeleteCycleState(pod)
			}
			stopCtx := t.Context()
			if tc.shutdown {
				// the retries check the context first, so AssumePod is never tried
				canceled, cancel := ctx.WithCancel(t.Context())
				cancel()
				stopCtx = canceled
			}

			var reserved, unreserved, unlocked, wrongArgs, unreserveLocked, rolledBackFirst atomic.Int32
			var rollback, badRollback atomic.Bool
			pm.reserveFn = func(p *v1.Pod, cs *framework.CycleState, nodeName string) {
				reserved.Add(1)
				if p.UID != pod.UID || cs != cycleState || nodeName != fakeNodeName {
					wrongArgs.Add(1)
				}
				if !taskWriteLocked(task) {
					unlocked.Add(1)
				}
				if tc.completeInReserve {
					// as if the pod was deleted and CompleteTask ran before the rollback
					task.sm.SetState(states.Completed)
				}
			}
			pm.unreserveFn = func(p *v1.Pod, cs *framework.CycleState, nodeName string) {
				if p.UID != pod.UID || cs != cycleState || nodeName != fakeNodeName {
					wrongArgs.Add(1)
				}
				if !taskLockFree(task) {
					unreserveLocked.Add(1)
				}
				if rollback.Load() {
					rolledBackFirst.Add(1)
				}
				// slow like an API call and counted when done, so an Unreserve still running after UpdateAllocation is caught
				time.Sleep(20 * time.Millisecond)
				unreserved.Add(1)
			}
			apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
				if request.Releases != nil {
					for _, rel := range request.Releases.AllocationsToRelease {
						if rel.TerminationType == si.TerminationType_SCHEDULING_FAILED_ON_RM {
							rollback.Store(true)
							if rel.ApplicationID != appID1 || rel.AllocationKey != taskUID1 || rel.PartitionName != constants.DefaultPartition ||
								cache.GetCycleState(pod) != nil {
								badRollback.Store(true)
							}
						}
					}
				}
				return nil
			})

			stopReading := readAllocationKey(t, task)
			err := NewAsyncRMCallback(task.context, stopCtx).UpdateAllocation(&si.AllocationResponse{
				New: []*si.Allocation{{ApplicationID: appID1, AllocationKey: taskUID1, NodeID: fakeNodeName}},
			})
			// Unreserve and the rollback must be done when UpdateAllocation returns
			unreserveCalls, rolledBack := unreserved.Load(), rollback.Load()
			stopReading()
			assert.NilError(t, err, "error updating allocation")
			assert.Equal(t, tc.reserveCalls, reserved.Load(), "unexpected number of Reserve calls")
			assert.Equal(t, int32(0), unlocked.Load(), "Reserve should run with the task lock held")
			assert.Equal(t, tc.unreserveCalls, unreserveCalls, "unexpected number of Unreserve calls")
			assert.Equal(t, int32(0), unreserveLocked.Load(), "Unreserve should run without the task lock")
			assert.Equal(t, int32(0), rolledBackFirst.Load(), "Unreserve should run before the rollback")
			assert.Equal(t, int32(0), wrongArgs.Load(), "the plugin should get the pod, cycle state and node of the allocation")
			assert.Equal(t, tc.rollback, rolledBack, "unexpected rollback")
			assert.Assert(t, !badRollback.Load(), "the rollback should release this allocation after its cycle state is deleted")
			assert.Equal(t, tc.rollback, cache.GetCycleState(pod) == nil, "the cycle state should be deleted only on rollback")
			kept := getDRAReservation(task)
			assert.Equal(t, tc.reservationKept, kept != nil, "unexpected reservation on the task")
			if kept != nil {
				assert.Assert(t, kept.cycleState == cycleState && kept.nodeName == fakeNodeName, "the reservation should keep the cycle state and node of the Reserve")
			}
			assert.Equal(t, tc.rollback, task.GetAllocationKey() == "", "the allocation key should be cleared only on rollback")
			assert.Equal(t, tc.allocateEvents, allocateEvents(), "unexpected number of TaskAllocated events")
			assert.Equal(t, tc.finalState, task.GetTaskState(), "unexpected task state")
		})
	}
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
