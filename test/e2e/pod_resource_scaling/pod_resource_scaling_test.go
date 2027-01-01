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

package pod_resource_scaling

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	v1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/version"
	"k8s.io/component-helpers/nodedeclaredfeatures/features/inplacepodresize"

	"github.com/apache/yunikorn-k8shim/pkg/cache"
	"github.com/apache/yunikorn-k8shim/pkg/common/utils"
	"github.com/apache/yunikorn-k8shim/test/e2e/framework/helpers/common"
	"github.com/apache/yunikorn-k8shim/test/e2e/framework/helpers/k8s"
	"github.com/apache/yunikorn-k8shim/test/e2e/framework/helpers/yunikorn"
)

var kClient k8s.KubeCtl
var restClient yunikorn.RClient
var ns string
var oldConfigMap = new(v1.ConfigMap)
var suiteName string
var k8sVer *version.Info

var _ = BeforeEach(func(ctx ginkgo.SpecContext) {
	// Skip if K8s version < 1.32
	var err error
	k8sVer, err = kClient.GetKubernetesVersion()
	Ω(err).NotTo(HaveOccurred())
	if k8sVer.Major < "1" || (k8sVer.Major == "1" && k8sVer.Minor < "32") {
		ginkgo.Skip("InPlacePodVerticalScaling requires K8s 1.32+")
	}

	// Register cleanup after creation succeeds, even if waiting for the
	// default service account fails. Never delete a pre-existing namespace.
	ns = "test-" + common.RandSeq(10)
	_, err = kClient.GetClient().CoreV1().Namespaces().Create(ctx, &v1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: map[string]string{"Name": ns}},
	}, metav1.CreateOptions{})
	Ω(err).NotTo(HaveOccurred())
	ginkgo.DeferCleanup(kClient.DeleteNamespace, ns)
	Ω(kClient.WaitForServiceAccountPresent(ns, "default", time.Minute)).To(gomega.Succeed())
	ginkgo.DeferCleanup(kClient.DeletePods, ns)
})

func verifyYunikornResourceUsage(appID, resourceName string, value int64) {
	err := utils.WaitForCondition(func() bool {
		app, err := restClient.GetAppInfo("default", "root."+ns, appID)
		if err != nil || app == nil {
			fmt.Println(err)
			return false
		}

		if app.Allocations == nil {
			fmt.Println(app)
			return false
		}

		for _, alloc := range app.Allocations {
			resVal, exists := alloc.ResourcePerAlloc[resourceName]
			if !exists {
				return false
			}

			if resVal == value {
				return true
			}
		}

		return false
	}, time.Second, 120*time.Second)
	Ω(err).NotTo(HaveOccurred(), fmt.Sprintf("Pod should be scheduled by YuniKorn with correct resource(%s) allocation", resourceName))
}

type podBudget struct {
	cpuMilli int64
	memoryMi int64
}

// Pod creation alone does not guarantee support for pod-level resize.
// Limit placement to capable nodes so a mixed cluster does not skip at random.
func resizeNode(nodes v1.NodeList, available map[string]v1.ResourceList) *v1.Node {
	for i := range nodes.Items {
		node := &nodes.Items[i]
		if node.Spec.Unschedulable || node.DeletionTimestamp != nil || node.Status.NodeInfo.OperatingSystem != "linux" ||
			!slices.Contains(node.Status.DeclaredFeatures, inplacepodresize.IPPRPodLevelResourcesFeatureGate) {
			continue
		}
		if slices.ContainsFunc(node.Spec.Taints, func(taint v1.Taint) bool {
			return taint.Effect == v1.TaintEffectNoSchedule || taint.Effect == v1.TaintEffectNoExecute
		}) {
			continue
		}
		ready := slices.ContainsFunc(node.Status.Conditions, func(c v1.NodeCondition) bool {
			return c.Type == v1.NodeReady && c.Status == v1.ConditionTrue
		})
		// Both the enlarged Pod (500m, 192Mi) and the blocker (100m, 32M) must fit.
		free := available[node.Name]
		if ready && free.Cpu().MilliValue() >= 600 && free.Memory().Value() >= (192<<20)+32_000_000 {
			return node
		}
	}
	return nil
}

func podResizeDisabled(err error) bool {
	cause, ok := k8serrors.StatusCause(err, metav1.CauseTypeForbidden)
	return k8serrors.IsInvalid(err) && ok && strings.Contains(cause.Message, inplacepodresize.IPPRPodLevelResourcesFeatureGate+"Enabled feature gate is disabled")
}

func verifyPodBudget(ctx ginkgo.SpecContext, pod *v1.Pod, generation int64, allocated, charged podBudget) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(ctx, func(g gomega.Gomega) {
		current, err := kClient.GetPod(pod.Name, ns)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(current.UID).To(Equal(pod.UID))
		g.Expect(current.Status.Phase).To(Equal(v1.PodRunning))
		g.Expect(current.Generation).To(Equal(generation))
		g.Expect(current.Spec.NodeName).To(Equal(pod.Spec.NodeName))
		g.Expect(current.Status.ObservedGeneration).To(Equal(generation))
		g.Expect(current.Status.AllocatedResources.Cpu().MilliValue()).To(Equal(allocated.cpuMilli))
		g.Expect(current.Status.AllocatedResources.Memory().Value()).To(Equal(allocated.memoryMi << 20))
		g.Expect(current.Spec.Containers[0].Resources.Requests).To(Equal(pod.Spec.Containers[0].Resources.Requests))
		g.Expect(current.Status.ContainerStatuses).To(gomega.HaveLen(1))
		g.Expect(current.Status.ContainerStatuses[0].ContainerID).To(Equal(pod.Status.ContainerStatuses[0].ContainerID))
		g.Expect(current.Status.ContainerStatuses[0].RestartCount).To(Equal(pod.Status.ContainerStatuses[0].RestartCount))

		deferred := false
		for _, condition := range current.Status.Conditions {
			if condition.Type == v1.PodResizePending && condition.Status == v1.ConditionTrue {
				if condition.ObservedGeneration != 0 {
					g.Expect(condition.ObservedGeneration).To(Equal(generation))
				}
				g.Expect(condition.Reason).To(Equal(v1.PodReasonDeferred))
				deferred = true
			}
			if condition.Type == v1.PodResizeInProgress {
				g.Expect(condition.Status).NotTo(Equal(v1.ConditionTrue))
			}
		}
		g.Expect(deferred).To(Equal(allocated != charged), "unexpected resize state for %s", current.Name)

		// Check both resources on the same allocation in a single scheduler snapshot.
		app, err := restClient.GetAppInfo("default", "root."+ns, pod.Labels["applicationId"])
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(app).NotTo(gomega.BeNil())
		g.Expect(app.Allocations).To(gomega.HaveLen(1))
		allocation := app.Allocations[0]
		g.Expect(allocation).NotTo(gomega.BeNil())
		g.Expect(allocation.AllocationKey).To(Equal(string(pod.UID)))
		g.Expect(allocation.ResourcePerAlloc["vcore"]).To(Equal(charged.cpuMilli))
		g.Expect(allocation.ResourcePerAlloc["memory"]).To(Equal(charged.memoryMi<<20),
			"YuniKorn memory for pod %s at generation %d", current.Name, generation)
	}, 60*time.Second, time.Second).MustPassRepeatedly(2).Should(gomega.Succeed())
}

var _ = ginkgo.Describe("InPlacePodVerticalScaling", func() {
	ginkgo.It("accounts for pod-level requests while a resize is deferred", func(ctx ginkgo.SpecContext) {
		nodes, err := kClient.GetNodes()
		Ω(err).NotTo(HaveOccurred())
		node := resizeNode(*nodes, kClient.GetNodesAvailRes(*nodes))
		if node == nil {
			ginkgo.Skip("No schedulable Linux node supports pod-level resize with enough room for both pods")
		}
		pod, err := k8s.InitSleepPod(k8s.SleepPodConfig{NS: ns, CPU: 100, Mem: 64})
		Ω(err).NotTo(HaveOccurred())
		pod.Spec.Affinity = &v1.Affinity{NodeAffinity: &v1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{NodeSelectorTerms: []v1.NodeSelectorTerm{{
				MatchFields: []v1.NodeSelectorRequirement{{Key: "metadata.name", Operator: v1.NodeSelectorOpIn, Values: []string{node.Name}}},
			}}},
		}}
		pod.Spec.Resources = &v1.ResourceRequirements{Requests: v1.ResourceList{
			v1.ResourceCPU:    resource.MustParse("250m"),
			v1.ResourceMemory: resource.MustParse("128Mi"),
		}}
		pod, err = kClient.CreatePod(pod, ns)
		Ω(err).NotTo(HaveOccurred())
		if pod.Spec.Resources == nil {
			ginkgo.Skip("Pod-level resources are unavailable on this API server")
		}
		Ω(kClient.WaitForPodRunning(ns, pod.Name, 60*time.Second)).NotTo(HaveOccurred())
		pod, err = kClient.GetPod(pod.Name, ns)
		Ω(err).NotTo(HaveOccurred())
		Ω(pod.Spec.NodeName).To(Equal(node.Name))
		Ω(pod.Status.ContainerStatuses).To(gomega.HaveLen(1))
		Ω(pod.Status.ContainerStatuses[0].ContainerID).NotTo(gomega.BeEmpty())

		patchBudget := func(target podBudget, opts metav1.PatchOptions) (*v1.Pod, error) {
			patch := fmt.Sprintf(`{"spec":{"resources":{"requests":{"cpu":"%dm","memory":"%dMi"}}}}`, target.cpuMilli, target.memoryMi)
			return kClient.GetClient().CoreV1().Pods(ns).Patch(ctx, pod.Name, types.MergePatchType, []byte(patch), opts, "resize")
		}
		resize := func(target podBudget) int64 {
			ginkgo.GinkgoHelper()
			updated, patchErr := patchBudget(target, metav1.PatchOptions{})
			Ω(patchErr).NotTo(HaveOccurred())
			Ω(updated.UID).To(Equal(pod.UID))
			Ω(updated.Spec.Resources).NotTo(gomega.BeNil())
			Ω(updated.Spec.Resources.Requests.Cpu().MilliValue()).To(Equal(target.cpuMilli))
			Ω(updated.Spec.Resources.Requests.Memory().Value()).To(Equal(target.memoryMi << 20))
			return updated.Generation
		}

		small, large := podBudget{250, 128}, podBudget{500, 192}
		// The API server can disable resize even when the kubelet advertises it.
		_, err = patchBudget(large, metav1.PatchOptions{DryRun: []string{metav1.DryRunAll}})
		if podResizeDisabled(err) {
			ginkgo.Skip("Pod-level resize is disabled on this API server")
		}
		Ω(err).NotTo(HaveOccurred())
		verifyPodBudget(ctx, pod, pod.Generation, small, small)
		By("Increasing the pod budget without changing container requests")
		verifyPodBudget(ctx, pod, resize(large), large, large)

		// A request for the node's allocatable CPU passes admission but cannot
		// be granted while another pod on the same node holds some CPU.
		blocker, err := k8s.InitSleepPod(k8s.SleepPodConfig{NS: ns, CPU: 100, Mem: 32})
		Ω(err).NotTo(HaveOccurred())
		blocker.Spec.Affinity = pod.Spec.Affinity.DeepCopy()
		_, err = kClient.CreatePod(blocker, ns)
		Ω(err).NotTo(HaveOccurred())
		Ω(kClient.WaitForPodRunning(ns, blocker.Name, 60*time.Second)).NotTo(HaveOccurred())
		blocker, err = kClient.GetPod(blocker.Name, ns)
		Ω(err).NotTo(HaveOccurred())
		Ω(blocker.Spec.NodeName).To(Equal(pod.Spec.NodeName))

		By("Reserving the requested CPU while retaining the allocated memory")
		fullCPU := node.Status.Allocatable.Cpu().MilliValue()
		generation := resize(podBudget{fullCPU, small.memoryMi})
		verifyPodBudget(ctx, pod, generation, large, podBudget{fullCPU, large.memoryMi})

		By("Replacing the deferred request with a smaller pod budget")
		verifyPodBudget(ctx, pod, resize(small), small, small)
	})

	ginkgo.It("Pod resources(cpu/memory) resize up", func() {
		// Create pod with initial resources
		sleepPodConfigs := k8s.SleepPodConfig{NS: ns, Time: 600, CPU: 100, Mem: 100, QOSClass: v1.PodQOSGuaranteed}
		pod, err := k8s.InitSleepPod(sleepPodConfigs)
		Ω(err).NotTo(HaveOccurred())

		// Create pod
		pod, err = kClient.CreatePod(pod, ns)
		Ω(err).NotTo(HaveOccurred())

		// Wait for pod running
		err = kClient.WaitForPodRunning(ns, pod.Name, 60*time.Second)
		Ω(err).NotTo(HaveOccurred())

		// Check if pod is scheduled by YuniKorn and verify CPU allocation is 100m
		verifyYunikornResourceUsage(pod.Labels["applicationId"], "vcore", 100)

		// Get initial pod restart count
		pod, err = kClient.GetPod(pod.Name, ns)
		Ω(err).NotTo(HaveOccurred())
		initialRestartCount := pod.Status.ContainerStatuses[0].RestartCount

		pod, err = kClient.ModifyResourceUsage(pod, ns, 200, 100)
		Ω(err).NotTo(HaveOccurred())

		Ω(pod.Status.ContainerStatuses[0].RestartCount).To(Equal(initialRestartCount), "Container should not have restarted")
		verifyYunikornResourceUsage(pod.Labels["applicationId"], "vcore", 200)

		pod, err = kClient.ModifyResourceUsage(pod, ns, 200, 200)
		Ω(err).NotTo(HaveOccurred())

		Ω(pod.Status.ContainerStatuses[0].RestartCount).To(Equal(initialRestartCount), "Container should not have restarted")
		verifyYunikornResourceUsage(pod.Labels["applicationId"], "memory", 200*1024*1024)
	})

	ginkgo.It("Pod resources(cpu/memory) resize down", func() {
		// Create pod with initial resources
		sleepPodConfigs := k8s.SleepPodConfig{NS: ns, Time: 600, CPU: 200, Mem: 200, QOSClass: v1.PodQOSGuaranteed}
		pod, err := k8s.InitSleepPod(sleepPodConfigs)
		Ω(err).NotTo(HaveOccurred())

		// Create pod
		pod, err = kClient.CreatePod(pod, ns)
		Ω(err).NotTo(HaveOccurred())

		// Wait for pod running
		err = kClient.WaitForPodRunning(ns, pod.Name, 60*time.Second)
		Ω(err).NotTo(HaveOccurred())

		// Check if pod is scheduled by YuniKorn and verify CPU allocation is 100m
		verifyYunikornResourceUsage(pod.Labels["applicationId"], "vcore", 200)

		// Get initial pod state
		pod, err = kClient.GetPod(pod.Name, ns)
		Ω(err).NotTo(HaveOccurred())
		initialStartTime := pod.Status.StartTime
		initialRestartCount := pod.Status.ContainerStatuses[0].RestartCount

		pod, err = kClient.ModifyResourceUsage(pod, ns, 100, 200)
		Ω(err).NotTo(HaveOccurred())

		// Wait for resource update to be reflected
		err = utils.WaitForCondition(func() bool {
			var currentPod *v1.Pod
			currentPod, err = kClient.GetPod(pod.Name, ns)
			if err != nil {
				return false
			}
			return currentPod.Spec.Containers[0].Resources.Requests.Cpu().MilliValue() == int64(100)
		}, time.Second, 120*time.Second)
		Ω(err).NotTo(HaveOccurred())

		Ω(pod.Status.StartTime).To(Equal(initialStartTime), "Pod should not have restarted")
		Ω(pod.Status.ContainerStatuses[0].RestartCount).To(Equal(initialRestartCount), "Container should not have restarted")
		verifyYunikornResourceUsage(pod.Labels["applicationId"], "vcore", 100)

		pod, err = kClient.ModifyResourceUsage(pod, ns, 100, 100)
		Ω(err).NotTo(HaveOccurred())
		Ω(pod.Status.StartTime).To(Equal(initialStartTime), "Pod should not have restarted")
		Ω(pod.Status.ContainerStatuses[0].RestartCount).To(Equal(initialRestartCount), "Container should not have restarted")
		verifyYunikornResourceUsage(pod.Labels["applicationId"], "memory", 100*1024*1024)
	})

	ginkgo.It("Pod resources(cpu/memory) resize to excessive values should fail", func() {
		// Create pod with initial resources
		sleepPodConfigs := k8s.SleepPodConfig{NS: ns, Time: 600, CPU: 100, Mem: 100, QOSClass: v1.PodQOSGuaranteed}
		pod, err := k8s.InitSleepPod(sleepPodConfigs)
		Ω(err).NotTo(HaveOccurred())

		// Create pod
		_, err = kClient.CreatePod(pod, ns)
		Ω(err).NotTo(HaveOccurred())

		// Wait for pod running
		err = kClient.WaitForPodRunning(ns, pod.Name, 60*time.Second)
		Ω(err).NotTo(HaveOccurred())

		// Check if pod is scheduled by YuniKorn and verify CPU allocation is 100m
		verifyYunikornResourceUsage(pod.Labels["applicationId"], "vcore", 100)

		// Get initial pod state
		pod, err = kClient.GetPod(pod.Name, ns)
		Ω(err).NotTo(HaveOccurred())
		initialStartTime := pod.Status.StartTime
		initialRestartCount := pod.Status.ContainerStatuses[0].RestartCount
		appID := pod.Labels["applicationId"]

		// Patch CPU/Memory to an excessive value
		pod, err = kClient.ModifyResourceUsage(pod, ns, 100000, 100000)

		// In K8s 1.36+, excessive resize requests are rejected at admission (403 Forbidden
		// with NodeCapacity reason) rather than being accepted and later marked Infeasible.
		if k8sVer.Minor < "36" {
			Ω(err).NotTo(HaveOccurred())

			// Wait for resource update to be reflected
			err = utils.WaitForCondition(func() bool {
				var currentPod *v1.Pod
				currentPod, err = kClient.GetPod(pod.Name, ns)
				if err != nil {
					return false
				}

				// only used in 1.32, it became deprecated in later versions
				if k8sVer.Major == "1" && k8sVer.Minor == "32" {
					return currentPod.Status.Resize == v1.PodResizeStatusInfeasible
				}

				// for 1.33+
				for _, condition := range currentPod.Status.Conditions {
					if condition.Type == v1.PodResizePending && condition.Reason == v1.PodReasonInfeasible {
						return true
					}
				}
				return false
			}, time.Second, 120*time.Second)
			Ω(err).NotTo(HaveOccurred())

			Ω(pod.Status.StartTime).To(Equal(initialStartTime), "Pod should not have restarted")
			Ω(pod.Status.ContainerStatuses[0].RestartCount).To(Equal(initialRestartCount), "Container should not have restarted")
		} else {
			// In K8s 1.36+, admission rejects excessive resize requests with 403 Forbidden
			Ω(err).To(Satisfy(k8serrors.IsForbidden), "Expected admission-level 403 Forbidden for excessive resize in K8s 1.36+")
		}

		// Verify pod resource usage is unchanged after set an excessive value
		verifyYunikornResourceUsage(appID, "vcore", 100)
	})

	ginkgo.It("Placeholder pod resize should be rejected", func() {
		const taskGroup = "groupa"
		appID := "appid-" + common.RandSeq(5)
		minResource := map[string]resource.Quantity{
			v1.ResourceCPU.String():    resource.MustParse("100m"),
			v1.ResourceMemory.String(): resource.MustParse("100M"),
		}

		// The originator is not a task group member, so it never replaces the placeholder.
		originator, err := k8s.InitTestPod(k8s.TestPodConfig{
			Name:   "gang-driver-pod-" + common.RandSeq(5),
			Labels: map[string]string{"applicationId": appID},
			Annotations: &k8s.PodAnnotation{
				TaskGroups:             []cache.TaskGroup{{Name: taskGroup, MinMember: 1, MinResource: minResource}},
				SchedulingPolicyParams: "placeholderTimeoutInSeconds=600",
			},
		})
		Ω(err).NotTo(HaveOccurred())
		_, err = kClient.CreatePod(originator, ns)
		Ω(err).NotTo(HaveOccurred())

		phPrefix := "tg-" + appID + "-" + taskGroup + "-"
		phRunning := v1.PodRunning
		err = kClient.WaitForPlaceholders(ns, phPrefix, 1, 60*time.Second, &phRunning)
		Ω(err).NotTo(HaveOccurred())
		phPods, err := kClient.ListPlaceholders(ns, phPrefix)
		Ω(err).NotTo(HaveOccurred())
		Ω(phPods).To(gomega.HaveLen(1))

		// Placeholders are Guaranteed: resize requests and limits together so that only the admission
		// controller can reject the request.
		var patch []map[string]interface{}
		for _, field := range []string{"requests", "limits"} {
			patch = append(patch,
				map[string]interface{}{"op": "replace", "path": "/spec/containers/0/resources/" + field + "/cpu", "value": "200m"},
				map[string]interface{}{"op": "replace", "path": "/spec/containers/0/resources/" + field + "/memory", "value": "200M"},
			)
		}
		_, err = kClient.PatchPod(&phPods[0], ns, patch, "resize")
		Ω(err).To(HaveOccurred())
		Ω(err.Error()).To(gomega.ContainSubstring("placeholder pod resize is not allowed"))
	})
})
