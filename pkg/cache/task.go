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
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/looplab/fsm"
	"go.uber.org/zap"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	podutil "k8s.io/kubernetes/pkg/api/v1/pod"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	"github.com/apache/yunikorn-k8shim/pkg/common"
	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
	"github.com/apache/yunikorn-k8shim/pkg/common/events"
	"github.com/apache/yunikorn-k8shim/pkg/common/utils"
	"github.com/apache/yunikorn-k8shim/pkg/dispatcher"
	"github.com/apache/yunikorn-k8shim/pkg/locking"
	"github.com/apache/yunikorn-k8shim/pkg/log"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

// retryBackoff controls the retry schedule for binding pod volumes and binding the
// pod to a node. Declared as a package variable so tests can shorten it.
var retryBackoff = wait.Backoff{
	Steps:    8, // total time is 1 + 2 + 4 + 8 + 16 + 30 + 30 + 30 = 121 seconds
	Duration: time.Second,
	Factor:   2,
	Cap:      30 * time.Second,
}

type Task struct {
	taskID        string
	alias         string
	applicationID string
	application   *Application
	podStatus     v1.PodStatus // pod status, maintained separately for efficiency reasons
	context       *Context
	createTime    time.Time
	placeholder   bool
	originator    bool
	sm            *fsm.FSM

	// set once, by Application.addTask
	addedAfterAppFailed bool

	// mutable resources, require locking
	allocationKey   string
	nodeName        string
	taskGroupName   string
	terminationType string
	schedulingState TaskSchedulingState
	resource        *si.Resource
	pod             *v1.Pod
	draReservation  *draReservation

	lock *locking.RWMutex
}

// draReservation is a DRA Reserve waiting for its bind. It keeps its own reference to the cycle state, as the
// cache drops it when the pod is removed and Unreserve still needs it.
type draReservation struct {
	cycleState *framework.CycleState
	nodeName   string
}

func NewTask(tid string, app *Application, ctx *Context, pod *v1.Pod) *Task {
	taskResource := common.GetPodResource(pod)
	return createTaskInternal(tid, app, taskResource, pod, false, "", ctx, false)
}

func NewTaskPlaceholder(tid string, app *Application, ctx *Context, pod *v1.Pod) *Task {
	taskResource := common.GetPodResource(pod)
	return createTaskInternal(tid, app, taskResource, pod, true, "", ctx, false)
}

func NewFromTaskMeta(tid string, app *Application, ctx *Context, metadata TaskMetadata, originator bool) *Task {
	taskPod := metadata.Pod
	taskResource := common.GetPodResource(taskPod)
	return createTaskInternal(
		tid,
		app,
		taskResource,
		metadata.Pod,
		metadata.Placeholder,
		metadata.TaskGroupName,
		ctx,
		originator)
}

func createTaskInternal(tid string, app *Application, resource *si.Resource,
	pod *v1.Pod, placeholder bool, taskGroupName string, ctx *Context, originator bool) *Task {
	task := &Task{
		taskID:          tid,
		alias:           fmt.Sprintf("%s/%s", pod.Namespace, pod.Name),
		applicationID:   app.GetApplicationID(),
		application:     app,
		pod:             pod,
		podStatus:       *pod.Status.DeepCopy(),
		resource:        resource,
		createTime:      pod.GetCreationTimestamp().Time,
		placeholder:     placeholder,
		taskGroupName:   taskGroupName,
		originator:      originator,
		context:         ctx,
		sm:              newTaskState(),
		schedulingState: TaskSchedPending,
		lock:            &locking.RWMutex{},
	}
	if tgName := utils.GetTaskGroupFromPodSpec(pod); tgName != "" {
		task.taskGroupName = tgName
	}
	task.initialize()
	return task
}

// event handling
func (task *Task) handle(te events.TaskEvent) error {
	task.lock.Lock()
	defer task.lock.Unlock()
	err := task.sm.Event(context.Background(), te.GetEvent(), task, te.GetArgs())
	// handle the same state transition not nil error (limit of fsm).
	if err != nil && err.Error() != "no transition" {
		return err
	}
	return nil
}

func (task *Task) canHandle(te events.TaskEvent) bool {
	task.lock.RLock()
	defer task.lock.RUnlock()
	return task.sm.Can(te.GetEvent())
}

func (task *Task) GetTaskPod() *v1.Pod {
	task.lock.RLock()
	defer task.lock.RUnlock()
	return task.pod
}

func (task *Task) GetTaskID() string {
	return task.taskID
}

func (task *Task) IsPlaceholder() bool {
	return task.placeholder
}

func (task *Task) GetTaskState() string {
	// fsm has its own internal lock, we don't need to hold node's lock here
	return task.sm.Current()
}

func (task *Task) setTaskGroupName(groupName string) {
	task.lock.Lock()
	defer task.lock.Unlock()
	task.taskGroupName = groupName
}

func (task *Task) setTaskTerminationType(terminationType string) {
	task.lock.Lock()
	defer task.lock.Unlock()
	task.terminationType = terminationType
}

func (task *Task) GetTaskTerminationType() string {
	task.lock.RLock()
	defer task.lock.RUnlock()
	return task.terminationType
}

func (task *Task) GetTaskGroupName() string {
	task.lock.RLock()
	defer task.lock.RUnlock()
	return task.taskGroupName
}

func (task *Task) GetNodeName() string {
	task.lock.RLock()
	defer task.lock.RUnlock()
	return task.nodeName
}

func (task *Task) DeleteTaskPod() error {
	return task.context.apiProvider.GetAPIs().KubeClient.Delete(context.Background(), task.GetTaskPod())
}

func (task *Task) UpdateTaskPodStatus(pod *v1.Pod) (*v1.Pod, error) {
	return task.context.apiProvider.GetAPIs().KubeClient.UpdateStatus(context.TODO(), pod)
}

func (task *Task) isTerminated() bool {
	for _, states := range TaskStates().Terminated {
		if task.GetTaskState() == states {
			return true
		}
	}
	return false
}

// task object initialization
// normally when task is added, the task state is New
// but during scheduler init after restart, we need to init the task state according to
// the task pod status. if the pod is already terminated,
// we should mark the task as completed according.
func (task *Task) initialize() {
	task.lock.Lock()
	defer task.lock.Unlock()

	// task already terminated, succeed or failed
	// that means the task was already allocated and completed
	// the resources were already released, instead of starting
	// from New, directly set the task to Completed
	if utils.IsPodTerminated(task.pod) {
		task.allocationKey = string(task.pod.UID)
		task.nodeName = task.pod.Spec.NodeName
		task.sm.SetState(TaskStates().Completed)
		log.Log(log.ShimCacheTask).Info("set task as Completed",
			zap.String("appID", task.applicationID),
			zap.String("taskID", task.taskID),
			zap.String("allocationKey", task.allocationKey),
			zap.String("nodeName", task.nodeName))
	}
}

func (task *Task) IsOriginator() bool {
	return task.originator
}

func (task *Task) isPreemptSelfAllowed() bool {
	return task.context.IsPodPreemptSelfAllowed(task.pod)
}

func (task *Task) isPreemptOtherAllowed() bool {
	policy := task.pod.Spec.PreemptionPolicy
	if policy == nil {
		return true
	}
	switch *policy {
	case v1.PreemptNever:
		return false
	case v1.PreemptLowerPriority:
		return true
	default:
		return true
	}
}

func (task *Task) SetTaskSchedulingState(state TaskSchedulingState) {
	task.lock.Lock()
	defer task.lock.Unlock()
	task.schedulingState = state
}

func (task *Task) MarkPreviouslyAllocated(allocationKey string, nodeID string) {
	task.sm.SetState(TaskStates().Bound)
	task.lock.Lock()
	defer task.lock.Unlock()
	task.schedulingState = TaskSchedAllocated
	task.allocationKey = allocationKey
	task.nodeName = nodeID
	if task.placeholder {
		log.Log(log.ShimCacheTask).Info("placeholder is bound",
			zap.String("appID", task.applicationID),
			zap.String("taskName", task.alias),
			zap.String("taskGroupName", task.taskGroupName))
		dispatcher.Dispatch(NewUpdateApplicationReservationEvent(task.applicationID))
	}
}

func (task *Task) GetTaskSchedulingState() TaskSchedulingState {
	task.lock.RLock()
	defer task.lock.RUnlock()
	return task.schedulingState
}

func (task *Task) handleSubmitTaskEvent() {
	log.Log(log.ShimCacheTask).Debug("scheduling pod",
		zap.String("podName", task.pod.Name))

	// send update allocation event to core
	task.updateAllocation()

	if !utils.PodAlreadyBound(task.pod) {
		// if this is a new request, add events to pod
		events.GetRecorder().Eventf(task.pod.DeepCopy(), nil, v1.EventTypeNormal, "Scheduling", "Scheduling",
			"%s is queued and waiting for allocation", task.alias)
		// if this task belongs to a task group, that means the app has gang scheduling enabled
		// in this case, post an event to indicate the task is being gang scheduled
		if !task.placeholder && task.taskGroupName != "" {
			events.GetRecorder().Eventf(task.pod.DeepCopy(), nil,
				v1.EventTypeNormal, "GangScheduling", "TaskGroupMatch",
				"Pod belongs to the taskGroup %s, it will be scheduled as a gang member", task.taskGroupName)
		}
	}
}

// updateAllocation updates the core scheduler when task information changes.
// This function must be called with the task lock held.
func (task *Task) updateAllocation() {
	// build preemption policy
	preemptionPolicy := &si.PreemptionPolicy{
		AllowPreemptSelf:  task.isPreemptSelfAllowed(),
		AllowPreemptOther: task.isPreemptOtherAllowed(),
	}

	// submit allocation
	rr := common.CreateAllocationForTask(
		task.applicationID,
		task.taskID,
		task.pod.Spec.NodeName,
		task.resource,
		task.placeholder,
		task.taskGroupName,
		task.pod,
		task.originator,
		preemptionPolicy)
	log.Log(log.ShimCacheTask).Debug("send update request", zap.Stringer("request", rr))
	if err := task.context.apiProvider.GetAPIs().SchedulerAPI.UpdateAllocation(rr); err != nil {
		log.Log(log.ShimCacheTask).Debug("failed to send allocation to scheduler", zap.Error(err))
		return
	}
}

// restoreAllocation sends the allocation of an allocated task to the core again. The core removes the allocation
// when the node is removed, the pod keeps running and the task is not changed, nothing else submits it again.
func (task *Task) restoreAllocation() {
	task.lock.Lock()
	defer task.lock.Unlock()
	state := task.GetTaskState()
	if state != TaskStates().Allocated && state != TaskStates().Bound {
		return
	}
	log.Log(log.ShimCacheTask).Info("restoring allocation of adopted pod",
		zap.String("appID", task.applicationID),
		zap.String("taskID", task.taskID),
		zap.String("taskAlias", task.alias),
		zap.String("nodeName", task.pod.Spec.NodeName))
	task.updateAllocation()
}

// this is called after task reaches PENDING state,
// submit the resource asks from this task to the scheduler core
func (task *Task) postTaskPending() {
	dispatcher.Dispatch(NewSubmitTaskEvent(task.applicationID, task.taskID))
}

// postTaskAllocated is called after task reaches ALLOCATED state.
// This routine binds the pod to the allocated node.
// It calls K8s api to bind a pod to the assigned node, this may need some time,
// so we do a delay binding, background process, to avoid blocking main process.
// Volume binding and pod binding are retried with a backoff; if they ultimately fail
// the allocation is rolled back to a pending ask so the core can re-schedule the task
// on a different node. A pod deleted before it is bound is released instead.
// On success we move the task to the next state BOUND.
func (task *Task) postTaskAllocated() {
	// Snapshot the fields needed for binding before launching the goroutine without re-acquiring the lock.
	// We already hold task.lock (via task.handle()) during state transitions.
	pod := task.pod
	alias := task.alias
	nodeName := task.nodeName
	allocationKey := task.allocationKey
	// the bind takes over the DRA reservation kept by UpdateAllocation
	var cycleState *framework.CycleState
	if task.draReservation != nil {
		cycleState = task.draReservation.cycleState
		task.draReservation = nil
	}

	go func(pod *v1.Pod, alias, nodeName, allocationKey string, cycleState *framework.CycleState) {
		// this lock is to protect the task from being modified while we are binding the pod to node
		// once all task related operations are done, release the lock
		// This is important specially while calling rollbackAllocation, which needs to acquire the context lock, so we cannot hold the task lock while calling it.
		task.lock.Lock()

		// delete the cycle state
		defer task.context.schedulerCache.DeleteCycleState(pod)

		// Perform DRA Bindings
		hasDRABindings := false
		if len(pod.Spec.ResourceClaims) > 0 {
			log.Log(log.ShimCacheTask).Debug("dra bindings",
				zap.String("podName", pod.Name),
				zap.String("podUID", string(pod.UID)),
				zap.String("node", nodeName))
			// without a Reserve kept by UpdateAllocation the bind fails and the pod is scheduled again
			if cycleState == nil || !task.context.preBind(string(pod.UID), nodeName) {
				// release task lock before calling rescheduleOnBindFailure to avoid deadlock
				task.lock.Unlock()
				task.rescheduleOnBindFailure(allocationKey, nodeName, cycleState, "PodDRABindFailure",
					fmt.Sprintf("Failed to bind dra for %s on node %s, it will be retried", alias, nodeName))
				return
			}
			hasDRABindings = true
		}

		if len(pod.Spec.Volumes) > 0 {
			// before binding pod to node, first bind volumes to pod
			log.Log(log.ShimCacheTask).Debug("bind pod volumes",
				zap.String("podName", pod.Name),
				zap.String("podUID", string(pod.UID)))
			if err := retry.OnError(retryBackoff, func(err error) bool {
				if strings.HasPrefix(err.Error(), "binding volumes:") {
					log.Log(log.ShimCacheTask).Warn("bind volumes to pod failed due to volume binding error, stopping retries",
						zap.String("taskID", task.taskID), zap.Error(err))
					return false
				}
				log.Log(log.ShimCacheTask).Error("bind volumes to pod failed, retrying",
					zap.String("taskID", task.taskID), zap.Error(err))
				return true
			}, func() error {
				return task.context.bindPodVolumes(pod)
			}); err != nil {
				if errors.Is(err, errPodRemoved) {
					task.releaseRemovedPod(pod, cycleState, nodeName, hasDRABindings)
					return
				}
				log.Log(log.ShimCacheTask).Error("bind volumes to pod failed after retries",
					zap.String("taskID", task.taskID),
					zap.Bool("hasDRABindings", hasDRABindings),
					zap.Error(err))
				// release task lock before calling rescheduleOnBindFailure to avoid deadlock
				task.lock.Unlock()
				task.rescheduleOnBindFailure(allocationKey, nodeName, cycleState, "PodVolumesBindFailure",
					fmt.Sprintf("Failed to bind volumes for %s on node %s, it will be retried", alias, nodeName))
				return
			}
		}
		log.Log(log.ShimCacheTask).Debug("bind pod",
			zap.String("podName", pod.Name),
			zap.String("podUID", string(pod.UID)))

		if err := retry.OnError(retryBackoff, func(err error) bool {
			if apierrors.IsNotFound(err) {
				return false
			}
			log.Log(log.ShimCacheTask).Error("bind pod to node failed, retrying",
				zap.String("taskID", task.taskID), zap.Error(err))
			return true
		}, func() error {
			return task.context.apiProvider.GetAPIs().KubeClient.Bind(pod, nodeName)
		}); err != nil {
			if apierrors.IsNotFound(err) {
				task.releaseRemovedPod(pod, cycleState, nodeName, hasDRABindings)
				return
			}
			log.Log(log.ShimCacheTask).Error("bind pod to node failed after retries",
				zap.String("taskID", task.taskID), zap.Error(err))
			task.lock.Unlock()
			task.rescheduleOnBindFailure(allocationKey, nodeName, cycleState, "PodBindFailure",
				fmt.Sprintf("Failed to bind %s to node %s, it will be retried", alias, nodeName))
			return
		}
		// post a message to indicate the pod gets its allocation
		events.GetRecorder().Eventf(pod.DeepCopy(),
			nil, v1.EventTypeNormal, "Scheduled", "Scheduled",
			"Successfully assigned %s to node %s", alias, nodeName)
		log.Log(log.ShimCacheTask).Info("successfully bound pod", zap.String("podName", pod.Name))

		task.schedulingState = TaskSchedAllocated

		dispatcher.Dispatch(NewBindTaskEvent(task.applicationID, task.taskID))
		task.lock.Unlock()
		events.GetRecorder().Eventf(pod.DeepCopy(), nil,
			v1.EventTypeNormal, "PodBindSuccessful", "PodBindSuccessful",
			"Pod %s is successfully bound to node %s", alias, nodeName)
	}(pod, alias, nodeName, allocationKey, cycleState)
}

// beforeTaskAllocated records the allocation before entering Allocated, where
// postTaskAllocated starts binding the pod.
func (task *Task) beforeTaskAllocated(allocationKey string, nodeID string) {
	task.allocationKey = allocationKey
	task.nodeName = nodeID
}

// afterTaskAllocated releases late allocations for deleted pods. This must be an
// after-event callback: Completed -> Completed does not enter a new state.
func (task *Task) afterTaskAllocated(eventSrc string) {
	if eventSrc == TaskStates().Completed {
		log.Log(log.ShimCacheTask).Info("task is already completed, invalidate the allocation",
			zap.String("currentTaskState", eventSrc),
			zap.String("allocationKey", task.allocationKey),
			zap.String("allocatedNode", task.nodeName))
		task.releaseAllocation(eventSrc, false)
	}
}

func (task *Task) postTaskBound() {
	if task.placeholder {
		log.Log(log.ShimCacheTask).Info("placeholder is bound",
			zap.String("appID", task.applicationID),
			zap.String("taskName", task.alias),
			zap.String("taskGroupName", task.taskGroupName))
		dispatcher.Dispatch(NewUpdateApplicationReservationEvent(task.applicationID))
	}
}

func (task *Task) postTaskRejected() {
	// currently, once task is rejected by scheduler, we directly move task to failed state.
	// so this function simply triggers the state transition when it is rejected.
	// but further, we can introduce retry mechanism if necessary.
	events.GetRecorder().Eventf(task.pod.DeepCopy(), nil,
		v1.EventTypeWarning, "TaskRejected", "TaskRejected",
		"Task %s is rejected by the scheduler", task.alias)
	dispatcher.Dispatch(NewFailTaskEvent(task.applicationID, task.taskID,
		fmt.Sprintf("task %s failed because it is rejected by scheduler", task.alias)))
}

// afterTaskFail releases the allocation after the FSM has dropped its locks.
func (task *Task) afterTaskFail(eventSrc string) {
	events.GetRecorder().Eventf(task.pod.DeepCopy(), nil,
		v1.EventTypeNormal, "TaskFailed", "TaskFailed",
		"Task %s is failed", task.alias)
	task.releaseAllocation(eventSrc, false)
}

// afterTaskCompleted releases the allocation after the FSM has dropped its locks.
func (task *Task) afterTaskCompleted(eventSrc string) {
	task.releaseAllocation(eventSrc, false)

	events.GetRecorder().Eventf(task.pod.DeepCopy(), nil,
		v1.EventTypeNormal, "TaskCompleted", "TaskCompleted",
		"Task %s is completed", task.alias)
}

// releaseAllocation sends the release request for the Allocation to the core.
// The caller must hold task.lock, without holding the FSM locks. eventSrc is the
// pre-transition state for task events, or the current state for deferred releases.
func (task *Task) releaseAllocation(eventSrc string, force bool) {
	terminationType := common.GetTerminationTypeFromString(task.terminationType)

	if !force && task.application.tryAddReleasableTask(task) {
		log.Log(log.ShimCacheTask).Info("not releasing task right now, app has not been accepted",
			zap.String("appState", task.application.sm.Current()))
		return
	}

	// scheduler api might be nil in some tests
	if task.context.apiProvider.GetAPIs().SchedulerAPI != nil {
		log.Log(log.ShimCacheTask).Debug("prepare to send release request",
			zap.String("applicationID", task.applicationID),
			zap.String("taskID", task.taskID),
			zap.String("taskAlias", task.alias),
			zap.String("allocationKey", task.allocationKey),
			zap.String("task", eventSrc),
			zap.String("terminationType", string(terminationType)))

		// send an AllocationReleaseRequest
		var releaseRequest *si.AllocationRequest
		s := TaskStates()

		// check if the task is in a state where it has not been allocated yet
		if eventSrc != s.New && eventSrc != s.Pending &&
			eventSrc != s.Scheduling && eventSrc != s.Rejected {
			// task is in a state where it might have been allocated
			if task.allocationKey == "" {
				log.Log(log.ShimCacheTask).Warn("BUG: task allocationKey is empty on release",
					zap.String("applicationID", task.applicationID),
					zap.String("taskID", task.taskID),
					zap.String("taskAlias", task.alias),
					zap.String("taskState", eventSrc))
			}
		}

		// create the release request
		releaseRequest = common.CreateReleaseRequestForTask(
			task.applicationID,
			task.taskID,
			task.application.partition,
			terminationType,
		)

		if releaseRequest.Releases != nil {
			log.Log(log.ShimCacheTask).Info("releasing allocations",
				zap.Int("numOfAllocationsToRelease", len(releaseRequest.Releases.AllocationsToRelease)))
		}
		if err := task.context.apiProvider.GetAPIs().SchedulerAPI.UpdateAllocation(releaseRequest); err != nil {
			log.Log(log.ShimCacheTask).Debug("failed to send scheduling request to scheduler", zap.Error(err))
		}
	}
}

// forceReleaseAllocation releases the allocation for callers that do not already hold the task
// lock. The application lock is taken before the task lock on every path that holds both.
func (task *Task) forceReleaseAllocation() {
	task.lock.Lock()
	defer task.lock.Unlock()
	task.releaseAllocation(task.GetTaskState(), true)
}

// some sanity checks before sending task for scheduling,
// this reduces the scheduling overhead by blocking such
// request away from the core scheduler.
func (task *Task) sanityCheckBeforeScheduling() error {
	return task.checkPodPVCs()
}

// throw a warning if the pod has inconsistent metadata
func (task *Task) checkPodMetadataBeforeScheduling() {
	// take a reference under the task lock: the informer can replace task.pod concurrently
	pod := task.GetTaskPod()
	appID := utils.GetApplicationIDFromPod(pod)
	ignoredAppIDLabels, ignoredAppIDAnnotation := utils.GetIgnoredLabelAnnotationInPod(pod, appID, constants.AppIdLabelKeys, constants.AppIdAnnotationKeys)
	if len(ignoredAppIDLabels) > 0 || len(ignoredAppIDAnnotation) > 0 {
		task.logIgnoredPodMetadata(pod, "app-id", appID, ignoredAppIDLabels, ignoredAppIDAnnotation)
	}

	queueName := utils.GetQueueNameFromPod(pod)
	ignoredQueueLabels, ignoredQueueAnnotation := utils.GetIgnoredLabelAnnotationInPod(pod, queueName, constants.QueueLabelKeys, constants.QueueAnnotationKeys)
	if len(ignoredQueueLabels) > 0 || len(ignoredQueueAnnotation) > 0 {
		task.logIgnoredPodMetadata(pod, "queue", queueName, ignoredQueueLabels, ignoredQueueAnnotation)
	}
}

func (task *Task) logIgnoredPodMetadata(pod *v1.Pod, metadataType string, finalValue string, ignoredLabel map[string]string, ignoredAnnotation map[string]string) {
	ignoredItems := make([]string, 0)
	for key, value := range ignoredLabel {
		ignoredItems = append(ignoredItems, fmt.Sprintf("(Label) %s: %s", key, value))
	}
	for key, value := range ignoredAnnotation {
		ignoredItems = append(ignoredItems, fmt.Sprintf("(Annotation) %s: %s", key, value))
	}
	logMessage := fmt.Sprintf("Found multiple '%s' value in pod. { podName: %s, finalValue: %s, ignored: [%s] }",
		metadataType, pod.Name, finalValue, strings.Join(ignoredItems, ", "))

	log.Log(log.ShimCacheTask).Warn(logMessage)
	events.GetRecorder().Eventf(pod.DeepCopy(),
		nil, v1.EventTypeWarning, "Scheduling", "Scheduling", logMessage)
}

func (task *Task) checkPodPVCs() error {
	task.lock.RLock()
	// Check PVCs used by the pod
	namespace := task.pod.Namespace
	manifest := &(task.pod.Spec)
	task.lock.RUnlock()
	for i := range manifest.Volumes {
		volume := &manifest.Volumes[i]
		if volume.PersistentVolumeClaim == nil {
			// Volume is not a PVC, ignore
			continue
		}
		pvcName := volume.PersistentVolumeClaim.ClaimName
		log.Log(log.ShimCacheTask).Debug("checking PVC", zap.String("name", pvcName))
		pvc, err := task.context.apiProvider.GetAPIs().PVCInformer.Lister().PersistentVolumeClaims(namespace).Get(pvcName)
		if err != nil {
			return err
		}
		if pvc.DeletionTimestamp != nil {
			return fmt.Errorf("persistentvolumeclaim %q is being deleted", pvc.Name)
		}
	}
	return nil
}

func (task *Task) UpdatePodCondition(podCondition *v1.PodCondition) (bool, *v1.Pod) {
	task.lock.Lock()
	defer task.lock.Unlock()

	status := task.podStatus.DeepCopy()
	pod := task.pod.DeepCopy()
	pod.Status = *status
	if !utils.PodUnderCondition(pod, podCondition) {
		log.Log(log.ShimContext).Debug("updating pod condition",
			zap.String("namespace", task.pod.Namespace),
			zap.String("name", task.pod.Name),
			zap.Any("podCondition", podCondition))
		if podutil.UpdatePodCondition(&task.podStatus, podCondition) {
			status = task.podStatus.DeepCopy()
			pod.Status = *status
			return true, pod
		}
	}

	return false, pod
}

func (task *Task) GetAllocationKey() string {
	task.lock.RLock()
	defer task.lock.RUnlock()
	return task.allocationKey
}

func (task *Task) setAllocationKey(allocationKey string) {
	task.lock.Lock()
	defer task.lock.Unlock()
	task.allocationKey = allocationKey
}

// reserveDRA runs the DRA Reserve and keeps the cycle state for the bind. A task that left Scheduling is skipped.
// A failed Reserve returns false and the cycle state to Unreserve, nil if the plugins did not run.
// Must be called without holding the task lock.
func (task *Task) reserveDRA(nodeName string) (*framework.CycleState, bool) {
	task.lock.Lock()
	defer task.lock.Unlock()
	if task.sm.Current() != TaskStates().Scheduling {
		return nil, true
	}
	cycleState, ok := task.context.reserve(string(task.pod.UID), nodeName)
	if ok {
		task.draReservation = &draReservation{cycleState: cycleState, nodeName: nodeName}
	}
	return cycleState, ok
}

// rollbackOnReserveFailure rolls back an allocation whose DRA Reserve failed in UpdateAllocation. The task state
// is left alone: the task never left Scheduling for this allocation, and may have completed since.
// Must be called without holding the task lock.
func (task *Task) rollbackOnReserveFailure(allocationKey, nodeID string, cycleState *framework.CycleState) {
	task.lock.Lock()
	alias := task.alias
	podCopy, appID, partition := task.clearAllocation()
	task.lock.Unlock()

	// even a failed Reserve can leave in-flight allocations, which must be released before returning to the core
	if cycleState != nil {
		task.context.unreserve(podCopy, cycleState, nodeID)
	}
	task.context.schedulerCache.DeleteCycleState(podCopy)
	task.rollbackAllocation(podCopy, appID, partition, allocationKey, "PodDRABindFailure",
		fmt.Sprintf("Failed to bind dra for %s on node %s, it will be retried", alias, nodeID))
}

// deleteDRAReservation undoes a DRA Reserve that no bind will use.
// This function must be called with the task lock held.
func (task *Task) deleteDRAReservation() {
	if task.draReservation == nil {
		return
	}
	pod, reservation := task.pod, task.draReservation
	task.draReservation = nil
	// Unreserve can call the API server, so it runs outside the task lock
	go func() {
		task.context.unreserve(pod, reservation.cycleState, reservation.nodeName)
		task.context.schedulerCache.DeleteCycleState(pod)
	}()
}

func (task *Task) FailWithEvent(errorMessage, actionReason string) {
	task.lock.RLock()
	defer task.lock.RUnlock()
	task.failWithEvent(errorMessage, actionReason)
}

func (task *Task) failWithEvent(errorMessage, actionReason string) {
	events.GetRecorder().Eventf(task.pod.DeepCopy(),
		nil, v1.EventTypeWarning, actionReason, actionReason, errorMessage)
	dispatcher.Dispatch(NewFailTaskEvent(task.applicationID, task.taskID, errorMessage))
}

// rollbackOnAssumePodFailure is called when AssumePod fails after all retries.
// It resets task state and notifies the core to move the allocation back to a
// pending ask so it can be re-scheduled on a different node.
// Must be called without holding the task lock.
func (task *Task) rollbackOnAssumePodFailure(allocationKey, nodeID string) {
	task.lock.Lock()
	alias := task.alias
	podCopy, appID, partition := task.clearAllocation()
	task.lock.Unlock()

	task.rollbackAllocation(podCopy, appID, partition, allocationKey, "AssumePodFailed",
		fmt.Sprintf("Node assignment failed for %s on node %s, it will be retried", alias, nodeID))
}

// clearAllocation clears the allocation key and node name, and returns a pod copy, the application ID and the partition.
// This function must be called with the task lock held.
func (task *Task) clearAllocation() (*v1.Pod, string, string) {
	task.allocationKey = ""
	task.nodeName = ""
	return task.pod.DeepCopy(), task.applicationID, task.application.partition
}

// rollbackAllocation resets the task allocation state and notifies the core to move
// the allocation back to a pending ask so it can be re-scheduled on a different node.
// Must be called without holding the task lock.
func (task *Task) rollbackAllocation(podCopy *v1.Pod, appID, partition, allocationKey, eventReason, eventMsg string) {
	// Post a warning event so operators can see the retry via kubectl describe pod.
	events.GetRecorder().Eventf(podCopy, nil,
		v1.EventTypeWarning, eventReason, eventReason, eventMsg)

	if len(podCopy.Spec.Volumes) > 0 {
		// Revert any PV/PVC assumptions made by the volume binder. Idempotent: safe to call
		// even if AssumePodVolumes was never reached or already cleaned up internally.
		task.context.revertPodVolumeAssumptions(allocationKey)
	}

	// Safe if the pod was never assumed.
	task.context.ForgetPod(allocationKey)

	// Notify the core to roll back the allocation to a pending ask.
	if schedulerAPI := task.context.apiProvider.GetAPIs().SchedulerAPI; schedulerAPI != nil {
		releaseRequest := common.CreateReleaseRequestForTask(
			appID,
			allocationKey,
			partition,
			si.TerminationType_SCHEDULING_FAILED_ON_RM,
		)
		if err := schedulerAPI.UpdateAllocation(releaseRequest); err != nil {
			log.Log(log.ShimCacheTask).Error("failed to send rollback request to scheduler",
				zap.String("appID", appID),
				zap.String("allocationKey", allocationKey),
				zap.Error(err))
		}
	}

	log.Log(log.ShimCacheTask).Info("task allocation rolled back, will retry on a different node",
		zap.String("appID", appID),
		zap.String("allocationKey", allocationKey))
}

// rescheduleOnBindFailure is called when volume or pod binding fails after all retries.
// Move the task back to Scheduling before rolling back the allocation, so a
// subsequent TaskAllocated event from the core (which requires Scheduling) is accepted.
// Must be called without holding the task lock as rollbackAllocation uses context lock.
func (task *Task) rescheduleOnBindFailure(allocationKey, nodeID string, cycleState *framework.CycleState, eventReason, eventMsg string) {
	task.lock.Lock()
	// Move the task back to Scheduling before releasing to the core, so the re-delivered
	// allocation (valid only from the Scheduling state) is accepted by the state machine.
	if task.sm.Current() != TaskStates().Scheduling {
		log.Log(log.ShimCacheTask).Info("task is not in Scheduling state, moving it back to Scheduling",
			zap.String("appID", task.applicationID),
			zap.String("taskID", task.taskID),
			zap.String("currentState", task.sm.Current()))
		task.sm.SetState(TaskStates().Scheduling)
	}
	podCopy, appID, partition := task.clearAllocation()
	task.lock.Unlock()

	// cycleState comes from the Reserve that the bind took over, nil if there was none.
	if len(podCopy.Spec.ResourceClaims) > 0 && cycleState != nil {
		task.context.unreserve(podCopy, cycleState, nodeID)
	}
	task.rollbackAllocation(podCopy, appID, partition, allocationKey, eventReason, eventMsg)
}

// releaseRemovedPod releases the allocation of a pod gone before its bind, as a rollback would leave the core an ask for it.
// It unlocks task.lock, which the caller holds.
func (task *Task) releaseRemovedPod(pod *v1.Pod, cycleState *framework.CycleState, nodeName string, hasDRABindings bool) {
	log.Log(log.ShimCacheTask).Info("pod was removed before it was bound, releasing the allocation",
		zap.String("taskID", task.taskID),
		zap.String("podName", pod.Name))
	task.releaseAllocation(task.GetTaskState(), false)
	task.lock.Unlock()
	if hasDRABindings {
		task.context.unreserve(pod, cycleState, nodeName)
	}
}

func (task *Task) SetTaskPod(pod *v1.Pod) {
	task.lock.Lock()
	defer task.lock.Unlock()

	task.pod = pod
	oldResource := task.resource
	newResource := common.GetPodResource(pod)
	if !common.Equals(oldResource, newResource) {
		// pod resources have changed
		task.resource = newResource

		// update allocation in core
		task.updateAllocation()
	}
}
