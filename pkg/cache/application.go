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
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/looplab/fsm"
	"go.uber.org/zap"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/apache/yunikorn-k8shim/pkg/common"
	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
	"github.com/apache/yunikorn-k8shim/pkg/common/events"
	"github.com/apache/yunikorn-k8shim/pkg/common/utils"
	"github.com/apache/yunikorn-k8shim/pkg/conf"
	"github.com/apache/yunikorn-k8shim/pkg/dispatcher"
	"github.com/apache/yunikorn-k8shim/pkg/locking"
	"github.com/apache/yunikorn-k8shim/pkg/log"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/api"
	siCommon "github.com/apache/yunikorn-scheduler-interface/lib/go/common"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

type Application struct {
	applicationID              string
	queue                      string
	partition                  string
	user                       string
	groups                     []string
	taskMap                    map[string]*Task
	tags                       map[string]string
	taskGroups                 []TaskGroup
	taskGroupsDefinition       string
	schedulingParamsDefinition string
	placeholderOwnerReferences []metav1.OwnerReference
	sm                         *fsm.FSM
	lock                       *locking.RWMutex
	schedulerAPI               api.SchedulerAPI
	placeholderAsk             *si.Resource // total placeholder request for the app (all task groups)
	placeholderTimeoutInSec    int64
	schedulingStyle            string
	originatingTask            *Task // Original Pod which creates the requests
	context                    *Context
	removeFromContext          bool // handle() does the removal: it needs the context lock

	// releaseableTasksLock protects the deferred queue independently of app.lock.
	// Never acquire app.lock or a task lock while holding this mutex.
	releaseableTasksLock locking.Mutex
	releaseableTasks     []*Task
}

const transitionErr = "no transition"

// String is called from paths that already hold the application lock, so it must stay
// lock-free. It reads only fields fixed at construction plus the state machine, which
// guards its own current state.
func (app *Application) String() string {
	return fmt.Sprintf("applicationID: %s, queue: %s, partition: %s, currentState: %s",
		app.applicationID, app.queue, app.partition, app.GetApplicationState())
}

func NewApplication(appID, queueName, user string, groups []string, tags map[string]string, scheduler api.SchedulerAPI) *Application {
	taskMap := make(map[string]*Task)
	app := &Application{
		applicationID:           appID,
		queue:                   queueName,
		partition:               constants.DefaultPartition,
		user:                    user,
		groups:                  groups,
		taskMap:                 taskMap,
		tags:                    tags,
		sm:                      newAppState(),
		taskGroups:              make([]TaskGroup, 0),
		lock:                    &locking.RWMutex{},
		schedulerAPI:            scheduler,
		placeholderTimeoutInSec: 0,
		schedulingStyle:         constants.SchedulingPolicyStyleParamDefault,
		releaseableTasks:        make([]*Task, 0),
	}
	return app
}

func (app *Application) handle(ev events.ApplicationEvent) error {
	removeFrom, err := app.runTransition(ev)
	// Context.RemoveApplication takes the context lock, which every other path takes before
	// the application lock, so the removal can only run once runTransition has released it.
	if removeFrom != nil {
		removeFrom.RemoveApplication(app.applicationID)
	}
	return err
}

// runTransition runs the event through the state machine while holding the application lock and
// reports the context the transition asked to remove the application from, if any.
func (app *Application) runTransition(ev events.ApplicationEvent) (*Context, error) {
	// Locking mechanism:
	// 1) when handle event transitions, we first obtain the object's lock,
	//    this helps us to place a pre-check before entering here, in case
	//    we receive some invalidate events. If this introduces performance
	//    regression, a possible way to optimize is to use a separate lock
	//    to protect the transition phase.
	// 2) Note, state machine calls those callbacks here, we must ensure
	//    they are lock-free calls. Otherwise the callback will be blocked
	//    because the lock is already held here. A lock that is ordered after
	//    this one, the task lock, is safe for a callback to take.
	app.lock.Lock()
	defer app.lock.Unlock()
	err := app.sm.Event(context.Background(), ev.GetEvent(), app, ev.GetArgs())
	var removeFrom *Context
	if app.removeFromContext {
		app.removeFromContext = false
		removeFrom = app.context
	}
	// handle the same state transition not nil error (limit of fsm).
	if err != nil && err.Error() != transitionErr {
		return removeFrom, err
	}
	return removeFrom, nil
}

func (app *Application) canHandle(ev events.ApplicationEvent) bool {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.sm.Can(ev.GetEvent())
}

func (app *Application) GetTask(taskID string) *Task {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.taskMap[taskID]
}

func (app *Application) GetApplicationID() string {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.applicationID
}

func (app *Application) GetQueue() string {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.queue
}

func (app *Application) GetUser() string {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.user
}

func (app *Application) setTaskGroupsDefinition(taskGroupsDef string) {
	app.lock.Lock()
	defer app.lock.Unlock()
	app.taskGroupsDefinition = taskGroupsDef
}

func (app *Application) GetTaskGroupsDefinition() string {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.taskGroupsDefinition
}

func (app *Application) setSchedulingParamsDefinition(schedParamsDef string) {
	app.lock.Lock()
	defer app.lock.Unlock()
	app.schedulingParamsDefinition = schedParamsDef
}

func (app *Application) GetSchedulingParamsDefinition() string {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.schedulingParamsDefinition
}

func (app *Application) setTaskGroups(taskGroups []TaskGroup) {
	app.lock.Lock()
	defer app.lock.Unlock()
	app.taskGroups = taskGroups
	for _, taskGroup := range app.taskGroups {
		app.placeholderAsk = common.Add(app.placeholderAsk, common.GetTGResource(taskGroup.MinResource, int64(taskGroup.MinMember)))
	}
}

func (app *Application) getPlaceholderAsk() *si.Resource {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.placeholderAsk
}

func (app *Application) getTaskGroups() []TaskGroup {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.taskGroups
}

func (app *Application) setPlaceholderOwnerReferences(ref []metav1.OwnerReference) {
	app.lock.Lock()
	defer app.lock.Unlock()
	app.placeholderOwnerReferences = ref
}

func (app *Application) getPlaceholderOwnerReferences() []metav1.OwnerReference {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.placeholderOwnerReferences
}

func (app *Application) setSchedulingStyle(schedulingStyle string) {
	app.lock.Lock()
	defer app.lock.Unlock()
	app.schedulingStyle = schedulingStyle
}

func (app *Application) setOriginatingTask(task *Task) {
	app.lock.Lock()
	defer app.lock.Unlock()
	app.originatingTask = task
}

func (app *Application) setContext(ctx *Context) {
	app.context = ctx
}

func (app *Application) GetOriginatingTask() *Task {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.originatingTask
}

func (app *Application) addTask(task *Task) {
	app.lock.Lock()
	defer app.lock.Unlock()
	if _, ok := app.taskMap[task.taskID]; ok {
		// skip adding duplicate task
		return
	}
	app.taskMap[task.taskID] = task
}

func (app *Application) RemoveTask(taskID string) {
	app.lock.Lock()
	defer app.lock.Unlock()
	app.removeTask(taskID)
}

func (app *Application) removeTask(taskID string) {
	if _, ok := app.taskMap[taskID]; !ok {
		log.Log(log.ShimCacheApplication).Debug("Attempted to remove non-existent task", zap.String("taskID", taskID))
		return
	}
	delete(app.taskMap, taskID)
	log.Log(log.ShimCacheApplication).Info("task removed",
		zap.String("appID", app.applicationID),
		zap.String("taskID", taskID))
}

func (app *Application) GetApplicationState() string {
	return app.sm.Current()
}

func (app *Application) GetPendingTasks() []*Task {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.getTasks(TaskStates().Pending)
}

func (app *Application) GetNewTasks() []*Task {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.getTasks(TaskStates().New)
}

func (app *Application) GetAllocatedTasks() []*Task {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.getTasks(TaskStates().Allocated)
}

func (app *Application) GetBoundTasks() []*Task {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.getTasks(TaskStates().Bound)
}

func (app *Application) GetPlaceHolderTasks() []*Task {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.getPlaceHolderTasks()
}

func (app *Application) getPlaceHolderTasks() []*Task {
	placeholders := make([]*Task, 0)
	for _, task := range app.taskMap {
		if task.placeholder {
			placeholders = append(placeholders, task)
		}
	}

	return placeholders
}

func (app *Application) getTasks(state string) []*Task {
	taskList := make([]*Task, 0)
	if len(app.taskMap) > 0 {
		for _, task := range app.taskMap {
			if task.GetTaskState() == state {
				taskList = append(taskList, task)
			}
		}
	}

	// sort the task based on creation time
	sort.Slice(taskList, func(i, j int) bool {
		l := taskList[i]
		r := taskList[j]
		if l.createTime.Unix() != r.createTime.Unix() {
			return l.createTime.Unix() < r.createTime.Unix()
		}
		return l.taskID < r.taskID
	})

	return taskList
}

func (app *Application) GetTags() map[string]string {
	return app.tags
}

func (app *Application) AreAllTasksTerminated() bool {
	app.lock.RLock()
	defer app.lock.RUnlock()
	return app.areAllTasksTerminated()
}

// areAllTasksTerminated must be called while the application lock is held.
func (app *Application) areAllTasksTerminated() bool {
	for _, task := range app.taskMap {
		if !task.isTerminated() {
			return false
		}
	}
	return true
}

// SetState is only for testing
// this is just used for testing, it is not supposed to change state like this
func (app *Application) SetState(state string) {
	app.lock.Lock()
	defer app.lock.Unlock()
	app.sm.SetState(state)
}

func (app *Application) TriggerAppSubmission() error {
	return app.handle(NewSubmitApplicationEvent(app.applicationID))
}

// Schedule is called in every scheduling interval,
// we are not using dispatcher here because we want to
// make state transition in sync mode in order to prevent
// generating too many duplicate events. However, it must
// ensure non of these calls is expensive, usually, they
// do nothing more than just triggering the state transition.
// return true if the app needs scheduling or false if not
func (app *Application) Schedule() bool {
	switch app.GetApplicationState() {
	case ApplicationStates().New:
		ev := NewSubmitApplicationEvent(app.GetApplicationID())
		if err := app.handle(ev); err != nil {
			log.Log(log.ShimCacheApplication).Warn("failed to handle SUBMIT app event",
				zap.Error(err))
		}
	case ApplicationStates().Accepted:
		// once the app is accepted by the scheduler core,
		// the next step is to send requests for scheduling
		// the app state could be transited to Reserving or Running
		// depends on if the app has gang members
		app.postAppAccepted()
	case ApplicationStates().Reserving:
		// during the Reserving state, only the placeholders
		// can be scheduled
		app.scheduleTasks(func(t *Task) bool {
			return t.placeholder
		})
		app.removeCompletedTasks()
		if len(app.GetNewTasks()) == 0 {
			return false
		}
	case ApplicationStates().Running:
		// during the Running state, only the regular pods
		// can be scheduled
		app.scheduleTasks(func(t *Task) bool {
			return !t.placeholder
		})
		app.removeCompletedTasks()
		if len(app.GetNewTasks()) == 0 {
			return false
		}
	default:
		log.Log(log.ShimCacheApplication).Debug("skipping scheduling application",
			zap.String("appState", app.GetApplicationState()),
			zap.String("appID", app.GetApplicationID()),
			zap.String("appState", app.GetApplicationState()))
		return false
	}
	return true
}

func (app *Application) scheduleTasks(taskScheduleCondition func(t *Task) bool) {
	for _, task := range app.GetNewTasks() {
		if taskScheduleCondition(task) {
			// for each new task, we do a sanity check before moving the state to Pending_Schedule
			if err := task.sanityCheckBeforeScheduling(); err == nil {
				// check inconsistent pod metadata before submitting the task
				task.checkPodMetadataBeforeScheduling()

				// note, if we directly trigger submit task event, it may spawn too many duplicate
				// events, because a task might be submitted multiple times before its state transits to PENDING.
				if handleErr := task.handle(
					NewSimpleTaskEvent(task.applicationID, task.taskID, InitTask)); handleErr != nil {
					// something goes wrong when transit task to PENDING state,
					// this should not happen because we already checked the state
					// before calling the transition. Nowhere to go, just log the error.
					log.Log(log.ShimCacheApplication).Warn("init task failed", zap.Error(err))
				}
			} else {
				events.GetRecorder().Eventf(task.GetTaskPod().DeepCopy(), nil, v1.EventTypeWarning, "FailedScheduling", "FailedScheduling", err.Error())
				log.Log(log.ShimCacheApplication).Debug("task is not ready for scheduling",
					zap.String("appID", task.applicationID),
					zap.String("taskID", task.taskID),
					zap.Error(err))
			}
		}
	}
}

func (app *Application) handleSubmitApplicationEvent() error {
	log.Log(log.ShimCacheApplication).Info("handle app submission",
		zap.Stringer("app", app),
		zap.Int("totalNumOfTasks", len(app.taskMap)),
		zap.String("clusterID", conf.GetSchedulerConf().ClusterID))

	if err := app.schedulerAPI.UpdateApplication(
		&si.ApplicationRequest{
			New: []*si.AddApplicationRequest{
				{
					ApplicationID: app.applicationID,
					QueueName:     app.queue,
					PartitionName: app.partition,
					Ugi: &si.UserGroupInformation{
						User:   app.user,
						Groups: app.groups,
					},
					Tags:                         app.tags,
					PlaceholderAsk:               app.placeholderAsk,
					ExecutionTimeoutMilliSeconds: app.placeholderTimeoutInSec * 1000,
					GangSchedulingStyle:          app.schedulingStyle,
				},
			},
			RmID: conf.GetSchedulerConf().ClusterID,
		}); err != nil {
		// submission failed
		log.Log(log.ShimCacheApplication).Warn("failed to submit new app request to core", zap.Error(err))
		dispatcher.Dispatch(NewFailApplicationEvent(app.applicationID, err.Error()))
		return err
	}
	return nil
}

// skipReservationStage decides whether the application can go straight to running. It reads the
// task groups and the task map, so it must be called with the application lock held.
func (app *Application) skipReservationStage() bool {
	// no task groups defined, skip reservation
	if len(app.taskGroups) == 0 {
		log.Log(log.ShimCacheApplication).Debug("Skip reservation stage: no task groups defined",
			zap.String("appID", app.applicationID))
		return true
	}

	// if there is any task already passed New state,
	// that means the scheduler has already tried to schedule it
	// in this case, we should skip the reservation stage
	if len(app.taskMap) > 0 {
		for _, task := range app.taskMap {
			if !task.IsPlaceholder() && task.GetTaskState() != TaskStates().New {
				log.Log(log.ShimCacheApplication).Debug("Skip reservation stage: found task already has been scheduled before.",
					zap.String("appID", app.applicationID),
					zap.String("taskID", task.GetTaskID()),
					zap.String("taskState", task.GetTaskState()))
				return true
			}
		}
	}
	return false
}

func (app *Application) postAppAccepted() {
	// if app has taskGroups defined, and it has no allocated tasks,
	// it goes to the Reserving state before getting to Running.
	// app could have allocated tasks upon a recovery, and in that case,
	// the reserving phase has already passed, no need to trigger that again.
	//
	// Schedule calls this outside of a state machine transition, so the application lock is not
	// held for it and has to be taken here: the task groups and the task map are written under
	// that lock while tasks are added to the application. Everything the decision needs is read
	// in one go, the lock is not held over the logging and the dispatch that follow.
	app.lock.RLock()
	numTaskGroups := len(app.taskGroups)
	numAllocatedTasks := len(app.getTasks(TaskStates().Allocated))
	skipReservation := app.skipReservationStage()
	app.lock.RUnlock()
	var ev events.SchedulingEvent
	log.Log(log.ShimCacheApplication).Debug("postAppAccepted on cached app",
		zap.String("appID", app.applicationID),
		zap.Int("numTaskGroups", numTaskGroups),
		zap.Int("numAllocatedTasks", numAllocatedTasks))
	if skipReservation {
		ev = NewRunApplicationEvent(app.applicationID)
		log.Log(log.ShimCacheApplication).Info("Skip the reservation stage",
			zap.String("appID", app.applicationID))
	} else {
		ev = NewSimpleApplicationEvent(app.applicationID, TryReserve)
		log.Log(log.ShimCacheApplication).Info("app has taskGroups defined, trying to reserve resources for gang members",
			zap.String("appID", app.applicationID))
	}
	dispatcher.Dispatch(ev)
}

// onResuming triggered when entering the resuming state which is triggered by the time out of the gang placeholders
// if SOFT gang scheduling is configured.
func (app *Application) onResuming() {
	if app.originatingTask != nil {
		events.GetRecorder().Eventf(app.originatingTask.GetTaskPod().DeepCopy(), nil, v1.EventTypeWarning, "GangScheduling",
			"GangSchedulingFailed", "Application %s resuming as non-gang application (SOFT)", app.applicationID)
	}
}

// isPlaceholderTimeoutElapsed returns true when the configured placeholder timeout has already
// elapsed since the application creation time. Used on restart to avoid creating placeholder
// pods that would immediately time out.
func (app *Application) isPlaceholderTimeoutElapsed() bool {
	if app.placeholderTimeoutInSec <= 0 {
		return false
	}
	creationTimeTag := app.tags[siCommon.DomainYuniKorn+siCommon.CreationTime]
	if creationTimeTag == "" {
		return false
	}
	createdAtSec, err := strconv.ParseInt(creationTimeTag, 10, 64)
	if err != nil {
		return false
	}
	elapsed := time.Since(time.Unix(createdAtSec, 0))
	return elapsed >= time.Duration(app.placeholderTimeoutInSec)*time.Second
}

// recoverableTasks returns the new tasks of the pods already bound to a node, real tasks first. The core then runs the
// application before its placeholders arrive, so their timeout releases them instead of failing the application.
func (app *Application) recoverableTasks() []*Task {
	var phs, tasks []*Task
	for _, task := range app.GetNewTasks() {
		if !utils.PodAlreadyBound(task.GetTaskPod()) {
			continue
		}
		if task.IsPlaceholder() {
			phs = append(phs, task)
		} else {
			tasks = append(tasks, task)
		}
	}
	return append(tasks, phs...)
}

// onRunning triggered when entering the running state. A running application does not schedule placeholders, so the
// pods of those never scheduled are deleted.
func (app *Application) onRunning() {
	for _, task := range app.taskMap {
		if task.IsPlaceholder() && task.GetTaskState() == TaskStates().New && !utils.IsAssignedPod(task.GetTaskPod()) {
			log.Log(log.ShimCacheApplication).Info("deleting placeholder that was never scheduled",
				zap.String("appID", app.applicationID),
				zap.String("taskID", task.taskID))
			if err := task.DeleteTaskPod(); err != nil {
				log.Log(log.ShimCacheApplication).Warn("failed to delete placeholder", zap.Error(err))
			}
		}
	}
}

// onReserving triggered when entering the reserving state.
// During normal operation this creates all the placeholders. During recovery this call could cause the application
// in the shim and core to progress to the next state.
func (app *Application) onReserving() {
	// if any placeholder already exist during recovery we might need to send
	// an event to trigger Application state change in the core
	switch {
	case len(app.getPlaceHolderTasks()) > 0:
		ev := NewUpdateApplicationReservationEvent(app.applicationID)
		dispatcher.Dispatch(ev)
	case app.isPlaceholderTimeoutElapsed():
		log.Log(log.ShimCacheApplication).Info("placeholder timeout exceeded on restart, not creating placeholders",
			zap.String("appID", app.applicationID),
			zap.String("schedulingStyle", app.schedulingStyle))
		if app.originatingTask != nil {
			events.GetRecorder().Eventf(app.originatingTask.GetTaskPod().DeepCopy(), nil, v1.EventTypeWarning, "GangScheduling",
				"PlaceholderTimeout", "Application %s placeholder timeout exceeded, not creating placeholders", app.applicationID)
		}
		if app.schedulingStyle == constants.SchedulingPolicyStyleParamValues["Hard"] {
			dispatcher.Dispatch(NewFailApplicationEvent(app.applicationID, constants.ApplicationInsufficientResourcesFailure))
		} else {
			dispatcher.Dispatch(NewRunApplicationEvent(app.applicationID))
		}
		return
	default:
		if app.originatingTask != nil {
			// not recovery or no placeholders created yet add an event to the pod
			events.GetRecorder().Eventf(app.originatingTask.GetTaskPod().DeepCopy(), nil, v1.EventTypeNormal, "GangScheduling",
				"CreatingPlaceholders", "Application %s creating placeholders", app.applicationID)
		}
	}

	go func() {
		// while doing reserving
		if err := getPlaceholderManager().createAppPlaceholders(app); err != nil {
			// creating placeholder failed
			getPlaceholderManager().cleanUp(app)
			// the gang scheduling style decides how the app progresses.
			// HARD fails the app, while SOFT falls back to normal scheduling
			originator := app.GetOriginatingTask()
			if app.schedulingStyle == constants.SchedulingPolicyStyleParamValues["Hard"] {
				if originator != nil {
					events.GetRecorder().Eventf(originator.GetTaskPod().DeepCopy(), nil, v1.EventTypeWarning, "GangScheduling",
						"PlaceholderCreateFailed", "Application %s placeholder creation failed, failing application, reason: %s", app.applicationID, err.Error())
				}
				dispatcher.Dispatch(NewFailApplicationEvent(app.applicationID,
					fmt.Sprintf("%s: %s", constants.ApplicationPlaceholderCreateFailure, err.Error())))
				return
			}
			if originator != nil {
				events.GetRecorder().Eventf(originator.GetTaskPod().DeepCopy(), nil, v1.EventTypeWarning, "GangScheduling",
					"PlaceholderCreateFailed", "Application %s placeholder creation failed, fall back to normal scheduling, reason: %s", app.applicationID, err.Error())
			}
			dispatcher.Dispatch(NewRunApplicationEvent(app.applicationID))
		}
	}()
}

// onReservationStateChange is called when there is an add or a release of a placeholder
// If we have all the required placeholders progress the application status, otherwise nothing happens
func (app *Application) onReservationStateChange() {
	if app.originatingTask != nil {
		events.GetRecorder().Eventf(app.originatingTask.GetTaskPod().DeepCopy(), nil, v1.EventTypeNormal, "GangScheduling",
			"PlaceholderAllocated", "Application %s placeholder has been allocated.", app.applicationID)
	}
	desireCounts := make(map[string]int32, len(app.taskGroups))
	for _, tg := range app.taskGroups {
		desireCounts[tg.Name] = tg.MinMember
	}

	for _, t := range app.getTasks(TaskStates().Bound) {
		if t.placeholder {
			taskGroupName := t.GetTaskGroupName()
			if _, ok := desireCounts[taskGroupName]; ok {
				desireCounts[taskGroupName]--
			} else {
				log.Log(log.ShimCacheApplication).Debug("placeholder taskGroupName set on pod is unknown for application",
					zap.String("application", app.applicationID),
					zap.String("podName", t.GetTaskPod().Name),
					zap.String("taskGroupName", taskGroupName))
			}
		}
	}

	// if any count is larger than 0 we need to wait for more placeholders
	for _, needed := range desireCounts {
		if needed > 0 {
			return
		}
	}

	if app.originatingTask != nil {
		// Now that all placeholders has been allocated, send a final conclusion message
		events.GetRecorder().Eventf(app.originatingTask.GetTaskPod().DeepCopy(), nil, v1.EventTypeNormal, "GangScheduling",
			"GangReservationComplete", "Application %s all placeholders are allocated. Transitioning to running state.", app.applicationID)
	}
	dispatcher.Dispatch(NewRunApplicationEvent(app.applicationID))
}

func (app *Application) handleRejectApplicationEvent(reason string) {
	log.Log(log.ShimCacheApplication).Info("app is rejected by scheduler", zap.String("appID", app.applicationID))
	app.clearReleaseableTasks()
	// for rejected apps, we directly move them to failed state
	dispatcher.Dispatch(NewFailApplicationEvent(app.applicationID,
		fmt.Sprintf("%s: %s", constants.ApplicationRejectedFailure, reason)))
}

func (app *Application) handleCompleteApplicationEvent() {
	getPlaceholderManager().cleanUpAsync(app)
}

func failTaskPodWithReasonAndMsg(task *Task, reason string, msg string) {
	podCopy := task.GetTaskPod().DeepCopy()
	podCopy.Status = v1.PodStatus{
		Phase:   v1.PodFailed,
		Reason:  reason,
		Message: msg,
	}
	log.Log(log.ShimCacheApplication).Info("setting pod to failed", zap.String("podName", task.GetTaskPod().Name))
	pod, err := task.UpdateTaskPodStatus(podCopy)
	if err != nil {
		log.Log(log.ShimCacheApplication).Error("failed to update task pod status", zap.Error(err))
	} else {
		log.Log(log.ShimCacheApplication).Info("new pod status", zap.String("status", string(pod.Status.Phase)))
	}
}

func (app *Application) handleFailApplicationEvent(errMsg string) {
	getPlaceholderManager().cleanUpAsync(app)
	app.clearReleaseableTasks()
	log.Log(log.ShimCacheApplication).Info("failApplication reason", zap.String("applicationID", app.applicationID), zap.String("errMsg", errMsg))
	// unallocated task states include New, Pending and Scheduling
	unalloc := app.getTasks(TaskStates().New)
	unalloc = append(unalloc, app.getTasks(TaskStates().Pending)...)
	unalloc = append(unalloc, app.getTasks(TaskStates().Scheduling)...)

	timeout := strings.Contains(errMsg, constants.ApplicationInsufficientResourcesFailure)
	rejected := strings.Contains(errMsg, constants.ApplicationRejectedFailure)
	placeholderCreateFailed := strings.Contains(errMsg, constants.ApplicationPlaceholderCreateFailure)
	// publish pod level event to unallocated pods
	for _, task := range unalloc {
		// Only need to fail the non-placeholder pod(s)
		switch {
		case timeout:
			failTaskPodWithReasonAndMsg(task, constants.ApplicationInsufficientResourcesFailure, "Scheduling has timed out due to insufficient resources")
		case rejected:
			failTaskPodWithReasonAndMsg(task, constants.ApplicationRejectedFailure, strings.TrimPrefix(errMsg, constants.ApplicationRejectedFailure+": "))
		case placeholderCreateFailed:
			failTaskPodWithReasonAndMsg(task, constants.ApplicationPlaceholderCreateFailure, strings.TrimPrefix(errMsg, constants.ApplicationPlaceholderCreateFailure+": "))
		}
		events.GetRecorder().Eventf(task.GetTaskPod().DeepCopy(), nil, v1.EventTypeWarning, "ApplicationFailed", "ApplicationFailed",
			"Application %s scheduling failed, reason: %s", app.applicationID, errMsg)
	}
}

func (app *Application) handleReleaseAppAllocationEvent(taskID string, terminationType string) {
	log.Log(log.ShimCacheApplication).Info("try to release pod from application",
		zap.String("appID", app.applicationID),
		zap.String("taskID", taskID),
		zap.String("terminationType", terminationType))

	if task, ok := app.taskMap[taskID]; ok {
		task.setTaskTerminationType(terminationType)
		app.publishPlaceholderTimeoutEvents(task)
		err := task.DeleteTaskPod()
		if err != nil {
			log.Log(log.ShimCacheApplication).Error("failed to release allocation from application", zap.Error(err))
		}
	} else {
		log.Log(log.ShimCacheApplication).Warn("task not found",
			zap.String("appID", app.applicationID),
			zap.String("taskID", taskID))
	}
}

func (app *Application) handleAppTaskCompletedEvent() {
	for _, task := range app.taskMap {
		if task.placeholder && task.GetTaskState() != TaskStates().Completed {
			return
		}
	}
	log.Log(log.ShimCacheApplication).Info("Resuming completed, start to run the app",
		zap.String("appID", app.applicationID))
	dispatcher.Dispatch(NewRunApplicationEvent(app.applicationID))
}

func (app *Application) publishPlaceholderTimeoutEvents(task *Task) {
	taskTerminationType := task.GetTaskTerminationType()
	if app.originatingTask != nil && task.IsPlaceholder() && taskTerminationType == si.TerminationType_name[int32(si.TerminationType_TIMEOUT)] {
		log.Log(log.ShimCacheApplication).Debug("trying to send placeholder timeout events to the original pod from application",
			zap.String("appID", app.applicationID),
			zap.Stringer("app request originating pod", app.originatingTask.GetTaskPod()),
			zap.String("taskID", task.taskID),
			zap.String("terminationType", taskTerminationType))
		events.GetRecorder().Eventf(app.originatingTask.GetTaskPod().DeepCopy(), nil, v1.EventTypeWarning, "GangScheduling",
			"PlaceholderTimeOut", "Application %s placeholder has been timed out", app.applicationID)
	}
}

func (app *Application) SetPlaceholderTimeout(timeout int64) {
	app.lock.Lock()
	defer app.lock.Unlock()
	app.placeholderTimeoutInSec = timeout
}

func (app *Application) removeCompletedTasks() {
	app.lock.Lock()
	defer app.lock.Unlock()
	for _, task := range app.taskMap {
		if task.isTerminated() {
			app.removeTask(task.taskID)
		}
	}
}

func (app *Application) tryAddReleasableTask(task *Task) bool {
	app.releaseableTasksLock.Lock()
	defer app.releaseableTasksLock.Unlock()

	current := app.sm.Current()
	if current == ApplicationStates().New ||
		current == ApplicationStates().Submitted {
		for _, existing := range app.releaseableTasks {
			if existing.taskID == task.taskID {
				return true
			}
		}
		app.releaseableTasks = append(app.releaseableTasks, task)
		return true
	}

	return false
}

func (app *Application) clearReleaseableTasks() {
	app.releaseableTasksLock.Lock()
	defer app.releaseableTasksLock.Unlock()
	app.releaseableTasks = nil
}

// flushReleaseableTasks replays deferred task releases after the application has been accepted
// by the scheduler core. Must be called while the application lock is held.
func (app *Application) flushReleaseableTasks() {
	app.releaseableTasksLock.Lock()
	tasks := app.releaseableTasks
	app.releaseableTasks = nil
	app.releaseableTasksLock.Unlock()
	if len(tasks) == 0 {
		return
	}

	if app.areAllTasksTerminated() {
		app.removeFromSchedulerCore()
		app.removeFromContext = true
		return
	}

	for _, task := range tasks {
		task.forceReleaseAllocation()
	}
}

func (app *Application) removeFromSchedulerCore() {
	log.Log(log.ShimCacheApplication).Info("removing application from scheduler core",
		zap.String("appID", app.applicationID))
	request := common.CreateUpdateRequestForRemoveApplication(app.applicationID, app.partition)
	if err := app.schedulerAPI.UpdateApplication(request); err != nil {
		log.Log(log.ShimCacheApplication).Warn("failed to remove application from scheduler core",
			zap.String("appID", app.applicationID),
			zap.Error(err))
	}
}
