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

package common

import (
	"maps"
	"slices"

	"go.uber.org/zap"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apiserver/pkg/util/feature"
	helpers "k8s.io/component-helpers/resource"
	"k8s.io/kubernetes/pkg/features"

	"github.com/apache/yunikorn-k8shim/pkg/log"
	siCommon "github.com/apache/yunikorn-scheduler-interface/lib/go/common"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

// resource builder is a helper struct to construct si resources
type ResourceBuilder struct {
	resourceMap map[string]*si.Quantity
}

func NewResourceBuilder() *ResourceBuilder {
	return &ResourceBuilder{
		resourceMap: make(map[string]*si.Quantity),
	}
}

func (w *ResourceBuilder) AddResource(name string, value int64) *ResourceBuilder {
	w.resourceMap[name] = &si.Quantity{Value: value}
	return w
}

func (w *ResourceBuilder) Build() *si.Resource {
	return &si.Resource{Resources: w.resourceMap}
}

// GetPodResource from a pod's containers and convert that into an internal resource.
// Scheduling only accounts for requests.
// Convert the pod into a resource to allow for pod count checks in quotas and nodes.
func GetPodResource(pod *v1.Pod) *si.Resource {
	podResource := &si.Resource{
		Resources: map[string]*si.Quantity{"pods": {Value: 1}},
	}

	// Init container statuses and pod statuses are reported in separate places, so build a fixed map here to make
	// this easier to compute. This is ever so slightly more resource-intensive than computing inline, but is far more
	// readable and less error prone. Since resource calculation is only done once per pod update, this overhead is
	// negligible.
	containerStatuses := make(map[string]*v1.ContainerStatus, len(pod.Status.ContainerStatuses)+len(pod.Status.InitContainerStatuses))
	for idx := range pod.Status.ContainerStatuses {
		containerStatuses[pod.Status.ContainerStatuses[idx].Name] = &pod.Status.ContainerStatuses[idx]
	}
	for idx := range pod.Status.InitContainerStatuses {
		containerStatuses[pod.Status.InitContainerStatuses[idx].Name] = &pod.Status.InitContainerStatuses[idx]
	}

	// Add usage for each container
	for _, container := range pod.Spec.Containers {
		podResource = Add(podResource, computeContainerResource(pod, &container, containerStatuses))
	}

	// each resource compare between initcontainer and sum of containers
	// InitContainers(i) requirement=sum(Sidecar requirement i-1)+InitContainer(i) request
	// max(sum(Containers requirement)+sum(Sidecar requirement), InitContainer(i) requirement)
	if len(pod.Spec.InitContainers) > 0 {
		podResource = checkInitContainerRequest(pod, podResource, containerStatuses)
	}

	// PodLevelResources feature:
	// alpha: v1.32
	// beta: v1.33
	if pod.Spec.Resources != nil && len(pod.Spec.Resources.Requests) > 0 {
		// Pod-level requests override the corresponding container totals.
		maps.Copy(podResource.Resources, getPodLevelResource(pod.Spec.Resources.Requests).GetResources())
	}

	// K8s EnableOverHead feature:
	// Enables PodOverhead, for accounting pod overheads which are specific to a given RuntimeClass
	var podOverHeadResource *si.Resource
	if pod.Spec.Overhead != nil {
		podOverHeadResource = getResource(pod.Spec.Overhead)
		podResource = Add(podResource, podOverHeadResource)
	}
	applyPodResizeStatus(pod, podResource, containerStatuses)
	if podOverHeadResource != nil {
		log.Log(log.ShimResources).Debug("Pod overhead specified, overall pod size adjusted",
			zap.String("taskID", string(pod.UID)),
			zap.Stringer("overallSize", podResource),
			zap.Stringer("overheadSize", podOverHeadResource))
	}

	return podResource
}

// computeContainerResource computes the max(spec...resources, status...allocatedResources, status...resources)
// per KEP-1287 (in-place update of pod resources), unless resize status is PodResizeStatusInfeasible.
func computeContainerResource(pod *v1.Pod, container *v1.Container, containerStatuses map[string]*v1.ContainerStatus) *si.Resource {
	combined := &si.Resource{Resources: make(map[string]*si.Quantity)}
	updateMax(combined, getResource(container.Resources.Requests))
	if containerStatus := containerStatuses[container.Name]; containerStatus != nil {
		if isResizeInfeasible(pod) && containerStatus.Resources != nil {
			// resize request was denied; use container status requests as current value
			return getResource(containerStatus.Resources.Requests)
		}
		updateMax(combined, getResource(containerStatus.AllocatedResources))
		if containerStatus.Resources != nil {
			updateMax(combined, getResource(containerStatus.Resources.Requests))
		}
	}
	return combined
}

// Older kubelets report the decision in status.resize instead of a condition.
func isResizeInfeasible(pod *v1.Pod) bool {
	return pod.Status.Resize == v1.PodResizeStatusInfeasible || helpers.IsPodResizeInfeasible(pod)
}

// PodResizeRequests returns millicores and bytes for node capacity checks.
// With pod-level reports, use the same calculation as GetPodResource without
// building a scheduler-interface resource for each container.
func PodResizeRequests(pod *v1.Pod) (int64, int64) {
	var total *si.Resource
	if len(pod.Status.AllocatedResources) == 0 && (pod.Status.Resources == nil || len(pod.Status.Resources.Requests) == 0) {
		total = GetPodResource(pod)
	} else {
		total = &si.Resource{Resources: make(map[string]*si.Quantity, 2)}
		applyPodResizeStatus(pod, total, nil)
	}
	return total.Resources[siCommon.CPU].GetValue(), total.Resources[siCommon.Memory].GetValue()
}

// StalePodRequest detects a larger pod readback left over after a container
// shrink on Kubernetes 1.36. Retain the old value until the kubelet has
// observed the update and every container reports its allocated request.
func StalePodRequest(pod *v1.Pod, name v1.ResourceName) bool {
	if pod.Spec.Resources != nil || pod.Status.Resources == nil || pod.Status.Phase != v1.PodRunning ||
		pod.Generation == 0 || pod.Status.ObservedGeneration != pod.Generation || pod.Status.Resize != "" {
		return false
	}
	allocated, ok := pod.Status.AllocatedResources[name]
	applied := pod.Status.Resources.Requests[name]
	if !ok || applied.Cmp(allocated) <= 0 {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if (condition.Type == v1.PodResizePending || condition.Type == v1.PodResizeInProgress) && condition.Status == v1.ConditionTrue {
			return false
		}
	}
	if len(pod.Spec.Containers) == 0 || len(pod.Status.ContainerStatuses) != len(pod.Spec.Containers) ||
		len(pod.Status.InitContainerStatuses) != len(pod.Spec.InitContainers) {
		return false
	}
	for _, statuses := range [][]v1.ContainerStatus{pod.Status.ContainerStatuses, pod.Status.InitContainerStatuses} {
		for i := range statuses {
			status := &statuses[i]
			if status.Resources == nil {
				return false
			}
			current, hasCurrent := status.Resources.Requests[name]
			request, hasRequest := status.AllocatedResources[name]
			if !hasCurrent || !hasRequest || current.Cmp(request) != 0 {
				return false
			}
		}
	}
	// An old allocation can still be reported by all containers together.
	// The aggregate must corroborate the new pod allocation.
	total := helpers.AggregateContainerRequests(pod, helpers.PodResourcesOptions{UseStatusResources: true})[name]
	total = total.DeepCopy()
	total.Add(pod.Spec.Overhead[name])
	return total.Equal(allocated)
}

// applyPodResizeStatus accounts for the largest of the allocated, applied and
// requested totals for each resizable resource. Ignore the requested size only
// when the resize is infeasible. Deferred requests can still be granted.
func applyPodResizeStatus(pod *v1.Pod, total *si.Resource, statuses map[string]*v1.ContainerStatus) {
	allocated := pod.Status.AllocatedResources
	var applied v1.ResourceList
	if pod.Status.Resources != nil {
		applied = pod.Status.Resources.Requests
	}
	infeasible := isResizeInfeasible(pod)
	withClaims := len(pod.Status.NodeAllocatableResourceClaimStatuses) > 0 && feature.DefaultFeatureGate.Enabled(features.DRANodeAllocatableResources)
	opts := helpers.PodResourcesOptions{ExcludeOverhead: true, UseDRANodeAllocatableResourceClaimStatus: withClaims}
	noReports := len(allocated) == 0 && len(applied) == 0
	var requests, fallback v1.ResourceList
	switch {
	case noReports && infeasible:
		// Kubelets without pod totals can still have a previous resize in
		// flight. Its allocation may be larger than the applied requests.
		requests = admittedPodRequests(pod, statuses, opts)
	case (!noReports || withClaims) && (allocated == nil || applied == nil):
		// A missing report needs a fallback. A missing key in a report does not.
		fallback = containerResizeRequests(pod, opts)
		// An applied pod budget overrides container totals. If that whole
		// report is missing, a container may still be using its old size.
		if pod.Spec.Resources != nil {
			for name := range pod.Spec.Resources.Requests {
				if _, ok := applied[name]; ok {
					delete(fallback, name)
				}
			}
		}
	}

	for _, name := range []v1.ResourceName{v1.ResourceCPU, v1.ResourceMemory} {
		key := string(name)
		if name == v1.ResourceCPU {
			key = siCommon.CPU
		}
		if noReports && !infeasible && !withClaims {
			// Drop implicit zeroes from runtime readbacks before the first
			// pod report. Keep explicit zero requests and existing allocations.
			if q := total.Resources[key]; q == nil || q.Value != 0 {
				continue
			}
		}
		reserved, hasAllocation := allocated[name]
		current, hasApplied := applied[name]
		// Only GetPodResource has already checked the containers for this key.
		if statuses != nil && !withClaims && !infeasible && !hasAllocation && !hasApplied && total.Resources[key] == nil {
			continue
		}
		if hasAllocation && hasApplied && !infeasible && !withClaims && StalePodRequest(pod, name) {
			current = reserved
		}
		reported := max(requestValue(name, reserved), requestValue(name, current))
		// Avoid recomputing requests in steady state.
		if !withClaims && hasAllocation && hasApplied && total.Resources[key] != nil && total.Resources[key].Value == reported {
			continue
		}
		if !infeasible && requests == nil {
			requests = podResizeTarget(pod, opts)
		}
		request, present := requests[name]
		// A zero reported only by a container must not introduce a new resource key.
		if value, ok := fallback[name]; ok && value.Cmp(request) > 0 {
			request, present = value, true
		}

		// Kubelet reports can already include overhead. Add it only to the
		// request, which may share a decimal quantity with the informer.
		if overhead, ok := pod.Spec.Overhead[name]; ok {
			request = request.DeepCopy()
			request.Add(overhead)
			present = true
		}
		if !present && !hasAllocation && !hasApplied {
			delete(total.Resources, key)
			continue
		}
		total.Resources[key] = &si.Quantity{Value: max(reported, requestValue(name, request))}
	}
}

func podResizeTarget(pod *v1.Pod, opts helpers.PodResourcesOptions) v1.ResourceList {
	// When both budgets are set, neither depends on container aggregation.
	if resources := pod.Spec.Resources; resources != nil {
		_, cpu := resources.Requests[v1.ResourceCPU]
		_, memory := resources.Requests[v1.ResourceMemory]
		if cpu && memory {
			return resources.Requests
		}
	}
	return helpers.PodRequests(pod, opts)
}

// Without pod reports, a fixed pod budget still applies. Replace rejected
// container requests with the last known allocation, leaving containers
// that have not reported any resources (e.g. still starting) intact.
func admittedPodRequests(pod *v1.Pod, statuses map[string]*v1.ContainerStatus, opts helpers.PodResourcesOptions) v1.ResourceList {
	admitted := func(containers []v1.Container) []v1.Container {
		result := slices.Clone(containers)
		for i := range result {
			status := statuses[result[i].Name]
			if status == nil {
				continue
			}
			if status.AllocatedResources != nil {
				result[i].Resources.Requests = status.AllocatedResources
			} else if status.Resources != nil {
				// An empty report means no previous requests. Falling back to
				// the spec here would count a rejected first request.
				result[i].Resources.Requests = status.Resources.Requests
			}
		}
		return result
	}
	local := *pod
	local.Spec.Containers = admitted(pod.Spec.Containers)
	local.Spec.InitContainers = admitted(pod.Spec.InitContainers)
	// The local spec no longer includes the rejected target. Compare whole
	// allocated and applied totals so container peaks are not added together.
	local.Status.Conditions = nil
	opts.UseStatusResources = true
	return helpers.PodRequests(&local, opts)
}

func containerResizeRequests(pod *v1.Pod, opts helpers.PodResourcesOptions) v1.ResourceList {
	// The Kubernetes helper checks the condition, not the legacy resize field.
	if pod.Status.Resize == v1.PodResizeStatusInfeasible {
		local := *pod
		local.Status.Conditions = []v1.PodCondition{{Type: v1.PodResizePending, Status: v1.ConditionTrue, Reason: v1.PodReasonInfeasible}}
		pod = &local
	}
	opts.UseStatusResources = true
	return helpers.AggregateContainerRequests(pod, opts)
}

func requestValue(name v1.ResourceName, q resource.Quantity) int64 {
	if name == v1.ResourceCPU {
		return q.MilliValue()
	}
	return q.Value()
}

// updateMax merges two resource lists into the leftmost, taking the max values of each resource type.
func updateMax(left *si.Resource, right *si.Resource) {
	// short-circuit out if empty
	if right == nil {
		return
	}
	for key, rValue := range right.GetResources() {
		lValue, ok := left.Resources[key]
		if !ok {
			// add new resource from right
			left.Resources[key] = rValue
			continue
		}
		if rValue.GetValue() > lValue.GetValue() {
			// update resource with larger right value
			left.Resources[key] = rValue
		}
	}
}

func checkInitContainerRequest(pod *v1.Pod, containersResources *si.Resource, containerStatuses map[string]*v1.ContainerStatus) *si.Resource {
	initMax := NewResourceBuilder().Build()
	var sideCarRequests *si.Resource // cumulative value of sidecar requests so far
	for _, c := range pod.Spec.InitContainers {
		ICResource := computeContainerResource(pod, &c, containerStatuses)
		// Add this container's resources to the resources for native sidecars that are already running
		currentIC := Add(ICResource, sideCarRequests)
		// if this is a native sidecar it keeps running: track it like that for the next init container
		if isSideCarContainer(&c) {
			sideCarRequests = Add(sideCarRequests, ICResource)
		}
		updateMax(initMax, currentIC)
	}
	// Add all the native sidecar resources to the pod size
	containersResources = Add(containersResources, sideCarRequests)
	// if IC run is requesting more resources than combined sidecars and other resources at any point adjust the pod size
	updateMax(containersResources, initMax)
	return containersResources
}

func isSideCarContainer(c *v1.Container) bool {
	return c.RestartPolicy != nil && *c.RestartPolicy == v1.ContainerRestartPolicyAlways
}

func GetNodeResource(nodeStatus *v1.NodeStatus) *si.Resource {
	// Capacity represents the total capacity of the node
	// Allocatable represents the resources of a node that are available for scheduling.
	// Each kubelet can reserve some resources from the scheduler.
	// We can rely on Allocatable resource here, because if it is not specified,
	// the default value is same as Capacity. (same behavior as the default-scheduler)
	return getResource(nodeStatus.Allocatable)
}

// parse cpu and memory from string to si.Resource, both of them are optional
// if parse failed with some errors, log the error and return a nil
func ParseResource(cpuStr, memStr string) *si.Resource {
	if cpuStr == "" && memStr == "" {
		return nil
	}

	result := NewResourceBuilder()
	if cpuStr != "" {
		if vcore, err := resource.ParseQuantity(cpuStr); err == nil {
			result.AddResource(siCommon.CPU, vcore.MilliValue())
		} else {
			log.Log(log.ShimResources).Error("failed to parse cpu resource",
				zap.String("cpuStr", cpuStr),
				zap.Error(err))
			return nil
		}
	}

	if memStr != "" {
		if mem, err := resource.ParseQuantity(memStr); err == nil {
			result.AddResource(siCommon.Memory, mem.Value())
		} else {
			log.Log(log.ShimResources).Error("failed to parse memory resource",
				zap.String("memStr", memStr),
				zap.Error(err))
			return nil
		}
	}

	return result.Build()
}

func GetResource(resMap map[string]string) *si.Resource {
	result := NewResourceBuilder()
	for resName, resValue := range resMap {
		switch resName {
		case v1.ResourceCPU.String():
			if actualValue, err := resource.ParseQuantity(resValue); err == nil {
				result.AddResource(siCommon.CPU, actualValue.MilliValue())
			} else {
				log.Log(log.ShimResources).Error("failed to parse cpu resource",
					zap.String("res name", "cpu"),
					zap.String("res value", resValue),
					zap.Error(err))
				return nil
			}
		default:
			if actualValue, err := resource.ParseQuantity(resValue); err == nil {
				result.AddResource(resName, actualValue.Value())
			} else {
				log.Log(log.ShimResources).Error("failed to parse resource",
					zap.String("res name", resName),
					zap.String("res value", resValue),
					zap.Error(err))
				return nil
			}
		}
	}
	return result.Build()
}

func GetTGResource(resMap map[string]resource.Quantity, members int64) *si.Resource {
	result := NewResourceBuilder()
	result.AddResource("pods", members)
	for resName, resValue := range resMap {
		switch resName {
		case v1.ResourceCPU.String():
			result.AddResource(siCommon.CPU, members*resValue.MilliValue())
		default:
			result.AddResource(resName, members*resValue.Value())
		}
	}
	return result.Build()
}

func getResource(resourceList v1.ResourceList) *si.Resource {
	resources := NewResourceBuilder()
	for name, value := range resourceList {
		switch name {
		case v1.ResourceCPU:
			vcore := value.MilliValue()
			resources.AddResource(siCommon.CPU, vcore)
		default:
			resources.AddResource(string(name), value.Value())
		}
	}
	return resources.Build()
}

func getPodLevelResource(resourceList v1.ResourceList) *si.Resource {
	resources := NewResourceBuilder()
	for name, value := range resourceList {
		if helpers.IsSupportedPodLevelResource(name) {
			switch name {
			case v1.ResourceCPU:
				vcore := value.MilliValue()
				resources.AddResource(siCommon.CPU, vcore)
			default:
				resources.AddResource(string(name), value.Value())
			}
		}
	}
	return resources.Build()
}

func Equals(left *si.Resource, right *si.Resource) bool {
	if left == right {
		return true
	}

	if left != nil && left.Resources != nil {
		for k, v := range left.Resources {
			if right == nil ||
				right.Resources[k] == nil ||
				right.Resources[k].Value != v.Value {
				return false
			}
		}
	}

	if right != nil && right.Resources != nil {
		for k, v := range right.Resources {
			if left == nil ||
				left.Resources[k] == nil ||
				left.Resources[k].Value != v.Value {
				return false
			}
		}
	}

	return true
}

func Add(left *si.Resource, right *si.Resource) *si.Resource {
	result := &si.Resource{Resources: make(map[string]*si.Quantity)}
	if left == nil && right == nil {
		return result
	}
	if right != nil {
		maps.Copy(result.Resources, right.Resources)
	}
	if left != nil {
		for k, v := range left.Resources {
			if er, ok := result.Resources[k]; ok {
				result.Resources[k] = &si.Quantity{Value: int64(er.Value + v.Value)}
				continue
			}
			result.Resources[k] = v
		}
	}
	return result
}

func Sub(left *si.Resource, right *si.Resource) *si.Resource {
	if left == nil {
		left = &si.Resource{}
	}
	if right == nil {
		return left
	}

	// clone left
	rb := NewResourceBuilder()
	for k, v := range left.Resources {
		rb.AddResource(k, v.Value)
	}
	result := rb.Build()

	// sub right
	for k, v := range right.Resources {
		if _, ok := result.Resources[k]; !ok {
			result.Resources[k] = &si.Quantity{
				Value: -v.Value,
			}
		} else {
			result.Resources[k].Value -= v.Value
		}
	}

	return result
}

func IsZero(r *si.Resource) bool {
	if r == nil {
		return true
	}
	for _, v := range r.Resources {
		if v.Value != 0 {
			return false
		}
	}
	return true
}
