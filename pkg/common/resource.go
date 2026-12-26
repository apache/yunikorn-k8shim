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

	"go.uber.org/zap"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	helpers "k8s.io/component-helpers/resource"

	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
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

	podResource := podContainerRequests(pod, containerStatuses)

	// PodLevelResources feature:
	// alpha: v1.32
	// beta: v1.33
	if pod.Spec.Resources != nil && len(pod.Spec.Resources.Requests) > 0 {
		// pod-level resources, if present, override sum of container-level resources
		// only memory and cpu are supported
		maps.Copy(podResource.Resources, getPodLevelResource(pod.Spec.Resources.Requests).GetResources())
	}

	// K8s EnableOverHead feature:
	// Enables PodOverhead, for accounting pod overheads which are specific to a given RuntimeClass
	if pod.Spec.Overhead != nil {
		podOverHeadResource := getResource(pod.Spec.Overhead)
		podResource = Add(podResource, podOverHeadResource)
		// Logging the overall pod size and pod overhead
		log.Log(log.ShimResources).Debug("Pod overhead specified, overall pod size adjusted",
			zap.String("taskID", string(pod.UID)),
			zap.Stringer("overallSize", podResource),
			zap.Stringer("overheadSize", podOverHeadResource))
	}

	return podResource
}

// An in-place resize can move requests between containers. Compare whole-pod
// totals so that peaks from different states are never added together.
func podContainerRequests(pod *v1.Pod, statuses map[string]*v1.ContainerStatus) *si.Resource {
	if isResizeInfeasible(pod) {
		// Keep the existing fallback for a denied resize if the kubelet
		// has not reported the applied requests for every container.
		return aggregateRequests(pod, func(c *v1.Container) *si.Resource {
			status := statuses[c.Name]
			if status != nil && status.Resources != nil {
				return getResource(status.Resources.Requests)
			}
			req := getResource(c.Resources.Requests)
			if status != nil {
				updateMax(req, getResource(status.AllocatedResources))
			}
			return req
		})
	}

	total := aggregateRequests(pod, func(c *v1.Container) *si.Resource {
		return getResource(c.Resources.Requests)
	})
	if len(statuses) == 0 {
		return total
	}
	// Match Kubernetes' container-level fallback order for missing lists:
	// applied -> allocated -> spec. A reported list is used as a whole.
	allocated := func(c *v1.Container) *si.Resource {
		if status := statuses[c.Name]; status != nil && status.AllocatedResources != nil {
			return getResource(status.AllocatedResources)
		}
		return getResource(c.Resources.Requests)
	}
	updateMax(total, aggregateRequests(pod, allocated))
	updateMax(total, aggregateRequests(pod, func(c *v1.Container) *si.Resource {
		status := statuses[c.Name]
		if status != nil && status.Resources != nil && status.Resources.Requests != nil {
			return getResource(status.Resources.Requests)
		}
		return allocated(c)
	}))
	return total
}

// isResizeInfeasible determines if a currently in-progress pod resize is infeasible. This takes into account both the
// current pod.Status.Resize field as well as the upcoming PodResizePending pod condition (in spec, but not yet
// implemented).
func isResizeInfeasible(pod *v1.Pod) bool {
	if pod.Status.Resize == v1.PodResizeStatusInfeasible {
		return true
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == constants.PodStatusPodResizePending && condition.Reason == string(v1.PodResizeStatusInfeasible) {
			return true
		}
	}
	return false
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

// Include running sidecars in both the init peak and the steady-state total.
// The callback returns a fresh SI resource, so its quantities can be accumulated in place.
func aggregateRequests(pod *v1.Pod, requests func(*v1.Container) *si.Resource) *si.Resource {
	containersResources := NewResourceBuilder().AddResource("pods", 1).Build()
	for i := range pod.Spec.Containers {
		for name, quantity := range requests(&pod.Spec.Containers[i]).Resources {
			if current := containersResources.Resources[name]; current != nil {
				current.Value += quantity.Value
			} else {
				containersResources.Resources[name] = quantity
			}
		}
	}
	if len(pod.Spec.InitContainers) == 0 {
		return containersResources
	}

	initMax := NewResourceBuilder().Build()
	var sideCarRequests *si.Resource // cumulative value of sidecar requests so far
	for i := range pod.Spec.InitContainers {
		c := &pod.Spec.InitContainers[i]
		ICResource := requests(c)
		// Add this container's resources to the resources for native sidecars that are already running
		currentIC := Add(ICResource, sideCarRequests)
		// if this is a native sidecar it keeps running: track it like that for the next init container
		if isSideCarContainer(c) {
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
