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

package external

import (
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/version"
	"k8s.io/apiserver/pkg/util/feature"
	helpers "k8s.io/component-helpers/resource"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	"github.com/apache/yunikorn-k8shim/pkg/common"
)

func hasPodTotals(pod *v1.Pod) bool {
	return len(pod.Status.AllocatedResources) > 0 || (pod.Status.Resources != nil && len(pod.Status.Resources.Requests) > 0)
}

// Keep the original pod for affinity, listers and node re-registration. NodeInfo
// uses CalculateResource both to add a pod and to remove it from a snapshot.
type resizePodInfo struct {
	fwk.PodInfo
	requests fwk.PodResource
}

func (p *resizePodInfo) CalculateResource() fwk.PodResource {
	return p.requests
}

func podInfoForNode(pod *v1.Pod, node *v1.Node) fwk.PodInfo {
	// Like NodeInfo.AddPod, keep the returned PodInfo for invalid affinity terms.
	info, err := framework.NewPodInfo(pod)
	if err != nil || (pod.Spec.Resources != nil && !feature.DefaultFeatureGate.Enabled(features.PodLevelResources)) {
		return info
	}
	base := mixedPodInfo(pod, info)
	// Keep the framework's other resources and scoring defaults.
	if requiresPodAccounting(pod) {
		requests := base.CalculateResource()
		stock := requests.Resource
		cpu, memory := common.PodResizeRequests(pod)
		if len(pod.Spec.Overhead) != 0 && node != nil {
			kubelet, err := version.ParseGeneric(node.Status.NodeInfo.KubeletVersion)
			if err == nil {
				if useKubeletOverhead(pod, kubelet, v1.ResourceCPU) {
					cpu = max(cpu, stock.GetMilliCPU())
				}
				if useKubeletOverhead(pod, kubelet, v1.ResourceMemory) {
					memory = max(memory, stock.GetMemory())
				}
			}
		}
		if cpu == stock.GetMilliCPU() && memory == stock.GetMemory() {
			return base
		}
		requests.Resource = &framework.Resource{
			MilliCPU:         cpu,
			Memory:           memory,
			EphemeralStorage: stock.GetEphemeralStorage(),
			AllowedPodNumber: stock.GetAllowedPodNumber(),
			ScalarResources:  stock.GetScalarResources(),
		}
		return &resizePodInfo{PodInfo: info, requests: requests}
	}
	return base
}

// Kubelet admission adds overhead to the pod status total even when the
// total already includes it (kubernetes/kubernetes#143257). In 1.36 this
// applies to resources with a pod budget, and in 1.37 to container-only
// requests as well. Keep this fit constraint separate from queue usage.
func useKubeletOverhead(pod *v1.Pod, kubelet *version.Version, name v1.ResourceName) bool {
	if _, ok := pod.Spec.Overhead[name]; !ok {
		return false
	}
	if kubelet.AtLeast(version.MajorMinor(1, 37)) {
		return true
	}
	if pod.Spec.Resources == nil {
		return false
	}
	_, hasBudget := pod.Spec.Resources.Requests[name]
	return hasBudget
}

func requiresPodAccounting(pod *v1.Pod) bool {
	if !hasPodTotals(pod) {
		// The framework drops unreported containers on rejection.
		return helpers.IsPodResizeInfeasible(pod) || pod.Status.Resize == v1.PodResizeStatusInfeasible
	}
	// A pod report may already include runtime overhead. A missing report
	// can also cause the framework to ignore the other report.
	partial := pod.Status.Resources == nil || pod.Status.Resources.Requests == nil || pod.Status.AllocatedResources == nil
	return feature.DefaultFeatureGate.Enabled(features.InPlacePodLevelResourcesVerticalScaling) &&
		(partial || len(pod.Spec.Overhead) != 0 || common.StalePodRequest(pod, v1.ResourceCPU) || common.StalePodRequest(pod, v1.ResourceMemory))
}

func mixedPodInfo(pod *v1.Pod, info fwk.PodInfo) fwk.PodInfo {
	if pod.Spec.Resources == nil {
		return info
	}
	enabled := feature.DefaultFeatureGate.Enabled(features.InPlacePodLevelResourcesVerticalScaling)
	if pod.Status.Resources == nil || !enabled {
		if len(pod.Spec.Overhead) == 0 {
			return info
		}
		// Without status totals, the framework adds overhead to a shallow
		// copy of the budget, possibly twice when calculating scoring defaults.
		// Decimal quantities share storage. Fold the overhead into a private
		// budget once and leave all other overhead to the framework.
		local := *pod
		local.Spec.Resources = pod.Spec.Resources.DeepCopy()
		local.Spec.Overhead = pod.Spec.Overhead.DeepCopy()
		for name, overhead := range local.Spec.Overhead {
			if budget, ok := local.Spec.Resources.Requests[name]; ok && helpers.IsSupportedPodLevelResource(name) {
				budget.Add(overhead)
				local.Spec.Resources.Requests[name] = budget
				delete(local.Spec.Overhead, name)
			}
		}
		return &resizePodInfo{PodInfo: info, requests: (&framework.PodInfo{Pod: &local}).CalculateResource()}
	}

	// If the API server did not default both budgets, a pod status total can
	// mask a larger container request for the resource without a pod budget.
	_, hasCPU := pod.Spec.Resources.Requests[v1.ResourceCPU]
	_, hasMemory := pod.Spec.Resources.Requests[v1.ResourceMemory]
	if hasCPU == hasMemory ||
		pod.Status.Resize == v1.PodResizeStatusInfeasible || helpers.IsPodResizeInfeasible(pod) {
		return info
	}
	name := v1.ResourceCPU
	if hasCPU {
		name = v1.ResourceMemory
	}
	allocated, hasAllocation := pod.Status.AllocatedResources[name]
	applied, hasApplied := pod.Status.Resources.Requests[name]
	if !hasAllocation && !hasApplied {
		return info
	}

	// A deferred request can still be granted. Only fill a missing budget
	// when it would increase the request above both reported totals.
	target := helpers.AggregateContainerRequests(pod, helpers.PodResourcesOptions{
		// When a whole report is missing, include any larger container allocation.
		UseStatusResources:                       pod.Status.AllocatedResources == nil || pod.Status.Resources.Requests == nil,
		UseDRANodeAllocatableResourceClaimStatus: feature.DefaultFeatureGate.Enabled(features.DRANodeAllocatableResources),
	})[name]
	if target.Cmp(allocated) <= 0 || target.Cmp(applied) <= 0 {
		return info
	}
	local := *pod
	local.Spec.Resources = pod.Spec.Resources.DeepCopy()
	local.Spec.Resources.Requests[name] = target
	calculation := &framework.PodInfo{Pod: &local}
	return &resizePodInfo{PodInfo: info, requests: calculation.CalculateResource()}
}
