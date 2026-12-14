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

package preemption_test

import (
	"fmt"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	v1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/apache/yunikorn-core/pkg/common/configs"
	"github.com/apache/yunikorn-core/pkg/webservice/dao"
	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
	tests "github.com/apache/yunikorn-k8shim/test/e2e"
	"github.com/apache/yunikorn-k8shim/test/e2e/framework/configmanager"
	"github.com/apache/yunikorn-k8shim/test/e2e/framework/helpers/common"
	"github.com/apache/yunikorn-k8shim/test/e2e/framework/helpers/k8s"
	"github.com/apache/yunikorn-k8shim/test/e2e/framework/helpers/yunikorn"
	siCommon "github.com/apache/yunikorn-scheduler-interface/lib/go/common"
)

var suiteName string
var kClient k8s.KubeCtl
var restClient yunikorn.RClient
var ns *v1.Namespace
var dev string
var oldConfigMap = new(v1.ConfigMap)

// Nodes
var Worker = ""
var WorkerMemRes int64
var sleepPodMemLimit int64
var sleepPodMemLimit2 int64
var taintKey = "e2e_test_preemption"
var nodesToTaint []string
var cantBeScheduledMesg = "The sleep pod %s can't be scheduled"
var deployMesg = "Deploy the sleep pod %s to the development namespace"

var _ = ginkgo.Describe("Preemption", func() {
	ginkgo.BeforeEach(func() {
		dev = "dev-" + common.RandSeq(5)
		ginkgo.By("Creating development namespace: " + dev)
		var err error
		ns, err = kClient.CreateNamespace(dev, nil)
		Ω(err).NotTo(HaveOccurred())
		Ω(ns.Status.Phase).To(gomega.Equal(v1.NamespaceActive))
	})

	ginkgo.It("Verify_basic_preemption", func() {
		ginkgo.By("A queue uses resource more than the guaranteed value even after removing one of the pods. The cluster doesn't have enough resource to deploy a pod in another queue which uses resource less than the guaranteed value.")
		// update config
		ginkgo.By(fmt.Sprintf("Update root.sandbox1 and root.sandbox2 with guaranteed memory %dM", sleepPodMemLimit))
		yunikorn.UpdateCustomConfigMapWrapper(oldConfigMap, "", func(sc *configs.SchedulerConfig) error {
			// remove placement rules so we can control queue
			sc.Partitions[0].PlacementRules = nil

			var err error
			if err = common.AddQueue(sc, "default", "root", configs.QueueConfig{
				Name:       "sandbox1",
				Resources:  configs.Resources{Guaranteed: map[string]string{"memory": fmt.Sprintf("%dM", sleepPodMemLimit)}},
				Properties: map[string]string{"preemption.delay": "1s"},
			}); err != nil {
				return err
			}

			if err = common.AddQueue(sc, "default", "root", configs.QueueConfig{
				Name:       "sandbox2",
				Resources:  configs.Resources{Guaranteed: map[string]string{"memory": fmt.Sprintf("%dM", sleepPodMemLimit)}},
				Properties: map[string]string{"preemption.delay": "1s"},
			}); err != nil {
				return err
			}
			return nil
		})

		// Define sleepPod
		sleepPodConfigs := createSandbox1SleepPodCofigs(3, 600, "root.sandbox1")
		sleepPod4Config := k8s.SleepPodConfig{Name: "sleepjob4", NS: dev, Mem: sleepPodMemLimit, Time: 600, Optedout: k8s.Allow, Labels: map[string]string{"queue": "root.sandbox2"}}
		sleepPodConfigs = append(sleepPodConfigs, sleepPod4Config)

		for _, config := range sleepPodConfigs {
			ginkgo.By(fmt.Sprintf(deployMesg, config.Name))
			sleepObj, podErr := k8s.InitSleepPod(config)
			Ω(podErr).NotTo(gomega.HaveOccurred())
			sleepRespPod, podErr := kClient.CreatePod(sleepObj, dev)
			gomega.Ω(podErr).NotTo(gomega.HaveOccurred())

			// Wait for pod to move to running state
			podErr = kClient.WaitForPodBySelectorRunning(dev,
				fmt.Sprintf("app=%s", sleepRespPod.Labels["app"]),
				120)
			gomega.Ω(podErr).NotTo(gomega.HaveOccurred())
		}

		// assert one of the pods in root.sandbox1 is preempted
		ginkgo.By("One of the pods in root.sanbox1 is preempted")
		sandbox1RunningPodsCnt := 0
		pods, err := kClient.ListPodsByLabelSelector(dev, "queue=root.sandbox1")
		gomega.Ω(err).NotTo(gomega.HaveOccurred())
		for _, pod := range pods.Items {
			if pod.DeletionTimestamp != nil {
				continue
			}
			if pod.Status.Phase == v1.PodRunning {
				sandbox1RunningPodsCnt++
			}
		}
		Ω(sandbox1RunningPodsCnt).To(gomega.Equal(2), "One of the pods in root.sandbox1 should be preempted")
	})

	ginkgo.It("Verify_no_preemption_on_resources_less_than_guaranteed_value", func() {
		ginkgo.By("A queue uses resource less than the guaranteed value can't be preempted.")
		// update config
		ginkgo.By(fmt.Sprintf("Update root.sandbox1 and root.sandbox2 with guaranteed memory %dM", WorkerMemRes))
		yunikorn.UpdateCustomConfigMapWrapper(oldConfigMap, "", func(sc *configs.SchedulerConfig) error {
			// remove placement rules so we can control queue
			sc.Partitions[0].PlacementRules = nil

			var err error
			if err = common.AddQueue(sc, "default", "root", configs.QueueConfig{
				Name:       "sandbox1",
				Resources:  configs.Resources{Guaranteed: map[string]string{"memory": fmt.Sprintf("%dM", WorkerMemRes)}},
				Properties: map[string]string{"preemption.delay": "1s"},
			}); err != nil {
				return err
			}

			if err = common.AddQueue(sc, "default", "root", configs.QueueConfig{
				Name:       "sandbox2",
				Resources:  configs.Resources{Guaranteed: map[string]string{"memory": fmt.Sprintf("%dM", WorkerMemRes)}},
				Properties: map[string]string{"preemption.delay": "1s"},
			}); err != nil {
				return err
			}
			return nil
		})

		// Define sleepPod
		sandbox1SleepPodConfigs := createSandbox1SleepPodCofigs(3, 30, "root.sandbox1")
		sleepPod4Config := k8s.SleepPodConfig{Name: "sleepjob4", NS: dev, Mem: sleepPodMemLimit, Time: 30, Optedout: k8s.Allow, Labels: map[string]string{"queue": "root.sandbox2"}}

		// Deploy pods in root.sandbox1
		for _, config := range sandbox1SleepPodConfigs {
			ginkgo.By(fmt.Sprintf(deployMesg, config.Name))
			sleepObj, podErr := k8s.InitSleepPod(config)
			Ω(podErr).NotTo(gomega.HaveOccurred())
			sleepRespPod, podErr := kClient.CreatePod(sleepObj, dev)
			gomega.Ω(podErr).NotTo(gomega.HaveOccurred())

			// Wait for pod to move to running state
			podErr = kClient.WaitForPodBySelectorRunning(dev,
				fmt.Sprintf("app=%s", sleepRespPod.Labels["app"]),
				30)
			gomega.Ω(podErr).NotTo(gomega.HaveOccurred())
		}

		// Deploy sleepjob4 pod in root.sandbox2
		ginkgo.By(fmt.Sprintf(deployMesg, sleepPod4Config.Name))
		sleepObj, podErr := k8s.InitSleepPod(sleepPod4Config)
		Ω(podErr).NotTo(gomega.HaveOccurred())
		sleepRespPod4, err := kClient.CreatePod(sleepObj, dev)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())

		// sleepjob4 pod can't be scheduled before pods in root.sandbox1 are succeeded
		ginkgo.By(fmt.Sprintf(cantBeScheduledMesg, sleepPod4Config.Name))
		err = kClient.WaitForPodUnschedulable(sleepRespPod4, 60*time.Second)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())

		// pods in root.sandbox1 can be succeeded
		ginkgo.By("The pods in root.sandbox1 can be succeeded")
		for _, config := range sandbox1SleepPodConfigs {
			err = kClient.WaitForPodSucceeded(dev, config.Name, 30*time.Second)
			gomega.Ω(err).NotTo(gomega.HaveOccurred())
		}
	})

	ginkgo.It("Verify_no_preemption_outside_fence", func() {
		ginkgo.By("The preemption can't go outside the fence.")
		// update config
		ginkgo.By(fmt.Sprintf("Update root.sandbox1 and root.sandbox2 with guaranteed memory %dM. The root.sandbox2 has fence preemption policy.", sleepPodMemLimit))
		yunikorn.UpdateCustomConfigMapWrapper(oldConfigMap, "", func(sc *configs.SchedulerConfig) error {
			// remove placement rules so we can control queue
			sc.Partitions[0].PlacementRules = nil

			var err error
			if err = common.AddQueue(sc, "default", "root", configs.QueueConfig{
				Name:       "sandbox1",
				Resources:  configs.Resources{Guaranteed: map[string]string{"memory": fmt.Sprintf("%dM", sleepPodMemLimit)}},
				Properties: map[string]string{"preemption.delay": "1s"},
			}); err != nil {
				return err
			}

			if err = common.AddQueue(sc, "default", "root", configs.QueueConfig{
				Name:       "sandbox2",
				Resources:  configs.Resources{Guaranteed: map[string]string{"memory": fmt.Sprintf("%dM", sleepPodMemLimit)}},
				Properties: map[string]string{"preemption.delay": "1s", "preemption.policy": "fence"},
			}); err != nil {
				return err
			}
			return nil
		})

		// Define sleepPod
		sandbox1SleepPodConfigs := createSandbox1SleepPodCofigs(3, 30, "root.sandbox1")
		sleepPod4Config := k8s.SleepPodConfig{Name: "sleepjob4", NS: dev, Mem: sleepPodMemLimit, Time: 30, Optedout: k8s.Allow, Labels: map[string]string{"queue": "root.sandbox2"}}

		// Deploy pods in root.sandbox1
		for _, config := range sandbox1SleepPodConfigs {
			ginkgo.By(fmt.Sprintf(deployMesg, config.Name))
			sleepObj, podErr := k8s.InitSleepPod(config)
			Ω(podErr).NotTo(gomega.HaveOccurred())
			sleepRespPod, podErr := kClient.CreatePod(sleepObj, dev)
			gomega.Ω(podErr).NotTo(gomega.HaveOccurred())

			// Wait for pod to move to running state
			podErr = kClient.WaitForPodBySelectorRunning(dev,
				fmt.Sprintf("app=%s", sleepRespPod.Labels["app"]),
				30)
			gomega.Ω(podErr).NotTo(gomega.HaveOccurred())
		}

		// Deploy sleepjob4 pod in root.sandbox2
		ginkgo.By(fmt.Sprintf(deployMesg, sleepPod4Config.Name))
		sleepObj, podErr := k8s.InitSleepPod(sleepPod4Config)
		Ω(podErr).NotTo(gomega.HaveOccurred())
		sleepRespPod4, err := kClient.CreatePod(sleepObj, dev)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())

		// sleepjob4 pod can't be scheduled before pods in root.sandbox1 are succeeded
		ginkgo.By(fmt.Sprintf(cantBeScheduledMesg, sleepPod4Config.Name))
		err = kClient.WaitForPodUnschedulable(sleepRespPod4, 60*time.Second)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())

		// pods in root.sandbox1 can be succeeded
		ginkgo.By("The pods in root.sandbox1 can be succeeded")
		for _, config := range sandbox1SleepPodConfigs {
			err = kClient.WaitForPodSucceeded(dev, config.Name, 30*time.Second)
			gomega.Ω(err).NotTo(gomega.HaveOccurred())
		}
	})

	ginkgo.It("Verify_preemption_on_priority_queue", func() {
		ginkgo.By("A task can only preempt a task with lower or equal priority")
		// update config
		ginkgo.By(fmt.Sprintf("Update root.parent.sandbox1, root.parent.low-priority, root.parent.high-priority with guaranteed memory %dM", sleepPodMemLimit))
		yunikorn.UpdateCustomConfigMapWrapper(oldConfigMap, "", func(sc *configs.SchedulerConfig) error {
			// remove placement rules so we can control queue
			sc.Partitions[0].PlacementRules = nil
			var err error
			if err = common.AddQueue(sc, "default", "root", configs.QueueConfig{
				Name:      "parent",
				Resources: configs.Resources{Max: map[string]string{"memory": fmt.Sprintf("%dM", 3*sleepPodMemLimit)}},
			}); err != nil {
				return err
			}
			if err = common.AddQueue(sc, "default", "root.parent", configs.QueueConfig{
				Name:       "high-priority",
				Resources:  configs.Resources{Guaranteed: map[string]string{"memory": fmt.Sprintf("%dM", sleepPodMemLimit)}},
				Properties: map[string]string{"preemption.delay": "1s", "priority.offset": "100"},
			}); err != nil {
				return err
			}

			if err = common.AddQueue(sc, "default", "root.parent", configs.QueueConfig{
				Name:       "sandbox1",
				Resources:  configs.Resources{Guaranteed: map[string]string{"memory": fmt.Sprintf("%dM", sleepPodMemLimit)}},
				Properties: map[string]string{"preemption.delay": "1s", "priority.offset": "0"},
			}); err != nil {
				return err
			}

			if err = common.AddQueue(sc, "default", "root.parent", configs.QueueConfig{
				Name:       "low-priority",
				Resources:  configs.Resources{Guaranteed: map[string]string{"memory": fmt.Sprintf("%dM", sleepPodMemLimit)}},
				Properties: map[string]string{"preemption.delay": "1s", "priority.offset": "-100"},
			}); err != nil {
				return err
			}
			return nil
		})

		// Define sleepPod
		sandbox1SleepPodConfigs := createSandbox1SleepPodCofigs(3, 60, "root.parent.sandbox1")
		sleepPod4Config := k8s.SleepPodConfig{Name: "sleepjob4", NS: dev, Mem: sleepPodMemLimit, Time: 600, Optedout: k8s.Allow, Labels: map[string]string{"queue": "root.parent.low-priority"}}
		sleepPod5Config := k8s.SleepPodConfig{Name: "sleepjob5", NS: dev, Mem: sleepPodMemLimit, Time: 600, Optedout: k8s.Allow, Labels: map[string]string{"queue": "root.parent.high-priority"}}

		for _, config := range sandbox1SleepPodConfigs {
			ginkgo.By(fmt.Sprintf(deployMesg, config.Name))
			sleepObj, podErr := k8s.InitSleepPod(config)
			Ω(podErr).NotTo(gomega.HaveOccurred())
			sleepRespPod, podErr := kClient.CreatePod(sleepObj, dev)
			gomega.Ω(podErr).NotTo(gomega.HaveOccurred())

			// Wait for pod to move to running state
			podErr = kClient.WaitForPodBySelectorRunning(dev,
				fmt.Sprintf("app=%s", sleepRespPod.Labels["app"]),
				60)
			gomega.Ω(podErr).NotTo(gomega.HaveOccurred())
		}

		// Deploy sleepjob4 pod in root.parent.low-priority
		ginkgo.By(fmt.Sprintf(deployMesg, sleepPod4Config.Name))
		sleepObj, podErr := k8s.InitSleepPod(sleepPod4Config)
		Ω(podErr).NotTo(gomega.HaveOccurred())
		sleepRespPod4, err := kClient.CreatePod(sleepObj, dev)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())

		// Deploy sleepjob5 pod in root.parent.high-priority
		ginkgo.By(fmt.Sprintf(deployMesg, sleepPod5Config.Name))
		sleepObj, podErr = k8s.InitSleepPod(sleepPod5Config)
		Ω(podErr).NotTo(gomega.HaveOccurred())
		sleepRespPod5, err := kClient.CreatePod(sleepObj, dev)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())

		// sleepjob4 pod can't be scheduled before pods in root.parent.sandbox1 are succeeded
		ginkgo.By(fmt.Sprintf(cantBeScheduledMesg, sleepPod4Config.Name))
		podErr = kClient.WaitForPodPending(dev, sleepPod4Config.Name, time.Duration(60)*time.Second)
		Ω(podErr).NotTo(HaveOccurred())

		ginkgo.By("Verify the sleep pod " + sleepPod4Config.Name + " request failed scheduling")
		podErr = restClient.WaitForAllocationLog("default", "root.parent.low-priority", sleepRespPod4.Labels["applicationId"], sleepPod4Config.Name, 60)
		Ω(podErr).NotTo(HaveOccurred())
		log, podErr := restClient.GetAllocationLog("default", "root.parent.low-priority", sleepRespPod4.Labels["applicationId"], sleepPod4Config.Name)
		Ω(podErr).NotTo(HaveOccurred())
		Ω(log).NotTo(gomega.BeNil(), "Log can't be empty")
		logEntries := yunikorn.AllocLogToStrings(log)
		Ω(logEntries).To(gomega.ContainElement(gomega.MatchRegexp(".*Not enough queue quota")), "Log entry message mismatch")

		// sleepjob5 pod can be scheduled before pods in root.parent.sandbox1 are succeeded
		ginkgo.By("The sleep pod " + sleepPod5Config.Name + " can be scheduled")
		err = kClient.WaitForPodScheduled(ns.Name, sleepRespPod5.Name, 90*time.Second)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())

		// assert one of the pods in root.sandbox1 is preempted
		ginkgo.By("One of the pods in root.parent.sanbox1 is preempted")
		sandbox1RunningPodsCnt := 0
		pods, err := kClient.ListPodsByLabelSelector(dev, "queue=root.parent.sandbox1")
		gomega.Ω(err).NotTo(gomega.HaveOccurred())
		for _, pod := range pods.Items {
			if pod.DeletionTimestamp != nil {
				continue
			}
			if pod.Status.Phase == v1.PodRunning {
				sandbox1RunningPodsCnt++
			}
		}
		Ω(sandbox1RunningPodsCnt).To(gomega.Equal(2), "One of the pods in root.parent.sandbox1 should be preempted")
	})

	ginkgo.It("Verify_allow_preemption_tag", func() {
		ginkgo.By("The value of 'false' for the allow preemption annotation on the PriorityClass moves the Pod to the back of the preemption list")
		// update config
		ginkgo.By(fmt.Sprintf("Update root.sandbox3, root.sandbox4 and root.sandbox5 with guaranteed memory %dM", sleepPodMemLimit2))
		yunikorn.UpdateCustomConfigMapWrapper(oldConfigMap, "", func(sc *configs.SchedulerConfig) error {
			// remove placement rules so we can control queue
			sc.Partitions[0].PlacementRules = nil

			var err error
			if err = common.AddQueue(sc, "default", "root", configs.QueueConfig{
				Name:       "sandbox3",
				Resources:  configs.Resources{Guaranteed: map[string]string{"memory": fmt.Sprintf("%dM", sleepPodMemLimit2)}},
				Properties: map[string]string{"preemption.delay": "1s"},
			}); err != nil {
				return err
			}

			if err = common.AddQueue(sc, "default", "root", configs.QueueConfig{
				Name:       "sandbox4",
				Resources:  configs.Resources{Guaranteed: map[string]string{"memory": fmt.Sprintf("%dM", sleepPodMemLimit2)}},
				Properties: map[string]string{"preemption.delay": "1s"},
			}); err != nil {
				return err
			}

			if err = common.AddQueue(sc, "default", "root", configs.QueueConfig{
				Name:       "sandbox5",
				Resources:  configs.Resources{Guaranteed: map[string]string{"memory": fmt.Sprintf("%dM", sleepPodMemLimit2)}},
				Properties: map[string]string{"preemption.delay": "1s"},
			}); err != nil {
				return err
			}
			return nil
		})

		// Define PriorityClass
		var preemptAllowPriorityClass = schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "allow-preemption",
				Annotations: map[string]string{constants.AnnotationAllowPreemption: constants.True},
			},
		}
		var preemptNotAllowPriorityClass = schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "preemption-not-allow",
				Annotations: map[string]string{constants.AnnotationAllowPreemption: constants.False},
			},
		}

		// Create PriorityClass
		ginkgo.By(fmt.Sprintf("Creating priority class %s", preemptAllowPriorityClass.Name))
		_, err := kClient.CreatePriorityClass(&preemptAllowPriorityClass)
		gomega.Ω(err).ShouldNot(HaveOccurred())
		ginkgo.By(fmt.Sprintf("Creating priority class %s", preemptNotAllowPriorityClass.Name))
		_, err = kClient.CreatePriorityClass(&preemptNotAllowPriorityClass)
		gomega.Ω(err).ShouldNot(HaveOccurred())

		// Define sleepPod
		sleepPod1Config := k8s.SleepPodConfig{Name: "sleepjob1", NS: dev, Mem: sleepPodMemLimit2, Time: 60, Optedout: k8s.NotConfig, Labels: map[string]string{"queue": "root.sandbox3"}}
		sleepPod2Config := k8s.SleepPodConfig{Name: "sleepjob2", NS: dev, Mem: sleepPodMemLimit2, Time: 60, Optedout: k8s.NotConfig, Labels: map[string]string{"queue": "root.sandbox3"}}
		sleepPod3Config := k8s.SleepPodConfig{Name: "sleepjob3", NS: dev, Mem: sleepPodMemLimit2, Time: 60, Optedout: k8s.NotConfig, Labels: map[string]string{"queue": "root.sandbox4"}}
		sleepPod4Config := k8s.SleepPodConfig{Name: "sleepjob4", NS: dev, Mem: sleepPodMemLimit2, Time: 60, Optedout: k8s.NotConfig, Labels: map[string]string{"queue": "root.sandbox4"}}
		sleepPod5Config := k8s.SleepPodConfig{Name: "sleepjob5", NS: dev, Mem: sleepPodMemLimit2, Time: 600, Optedout: k8s.NotConfig, Labels: map[string]string{"queue": "root.sandbox5"}}

		for _, config := range []k8s.SleepPodConfig{sleepPod1Config, sleepPod2Config, sleepPod3Config, sleepPod4Config} {
			ginkgo.By(fmt.Sprintf(deployMesg, config.Name))
			sleepObj, podErr := k8s.InitSleepPod(config)

			// Setting PriorityClasses for Pods in a specific queue
			if config.Name == "sleepjob3" || config.Name == "sleepjob4" {
				sleepObj.Spec.PriorityClassName = "preemption-not-allow"
			} else {
				sleepObj.Spec.PriorityClassName = "allow-preemption"
			}

			Ω(podErr).NotTo(gomega.HaveOccurred())
			sleepRespPod, podErr := kClient.CreatePod(sleepObj, dev)
			gomega.Ω(podErr).NotTo(gomega.HaveOccurred())

			// Wait for pod to move to running state
			podErr = kClient.WaitForPodBySelectorRunning(dev,
				fmt.Sprintf("app=%s", sleepRespPod.Labels["app"]),
				60)
			gomega.Ω(podErr).NotTo(gomega.HaveOccurred())
		}

		// Deploy sleepjob5 pod in root.sandbox5
		ginkgo.By(fmt.Sprintf(deployMesg, sleepPod5Config.Name))
		sleepObj, podErr := k8s.InitSleepPod(sleepPod5Config)
		Ω(podErr).NotTo(gomega.HaveOccurred())
		sleepRespPod5, err := kClient.CreatePod(sleepObj, dev)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())

		// sleepjob5 pod can be scheduled before pods in root.sandbox3 are succeeded
		ginkgo.By("The sleep pod " + sleepPod5Config.Name + " can be scheduled")
		err = kClient.WaitForPodScheduled(ns.Name, sleepRespPod5.Name, 90*time.Second)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())

		// assert one of the pods in root.sandbox3 is preempted
		ginkgo.By("One of the pods in root.sanbox4 is preempted")
		sandbox3RunningPodsCnt := 0
		pods, err := kClient.ListPodsByLabelSelector(dev, "queue=root.sandbox3")
		gomega.Ω(err).NotTo(gomega.HaveOccurred())
		for _, pod := range pods.Items {
			if pod.DeletionTimestamp != nil {
				continue
			}
			if pod.Status.Phase == v1.PodRunning {
				sandbox3RunningPodsCnt++
			}
		}
		Ω(sandbox3RunningPodsCnt).To(gomega.Equal(1), "One of the pods in root.sandbox3 should be preempted")

		ginkgo.By(fmt.Sprintf("Removing priority class %s", preemptAllowPriorityClass.Name))
		err = kClient.DeletePriorityClass(preemptAllowPriorityClass.Name)
		gomega.Ω(err).ShouldNot(HaveOccurred())
		ginkgo.By(fmt.Sprintf("Removing priority class %s", preemptNotAllowPriorityClass.Name))
		err = kClient.DeletePriorityClass(preemptNotAllowPriorityClass.Name)
		gomega.Ω(err).ShouldNot(HaveOccurred())
	})

	ginkgo.It("Verify_foreign_pod_preemption", func() {
		ginkgo.By("Configure root.sandbox1 with guaranteed memory and short preemption delay")
		yunikorn.UpdateCustomConfigMapWrapper(oldConfigMap, "", func(sc *configs.SchedulerConfig) error {
			sc.Partitions[0].PlacementRules = nil
			return common.AddQueue(sc, "default", "root", configs.QueueConfig{
				Name:       "sandbox1",
				Resources:  configs.Resources{Guaranteed: map[string]string{"memory": fmt.Sprintf("%dM", WorkerMemRes)}},
				Properties: map[string]string{"preemption.delay": "1s"},
			})
		})

		foreignNS := "foreign-" + common.RandSeq(5)
		ginkgo.By("Creating YuniKorn-bypassed namespace for foreign pods: " + foreignNS)
		_, err := kClient.CreateNamespace(foreignNS, map[string]string{
			constants.AnnotationEnableYuniKorn: constants.False,
		})
		gomega.Ω(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() {
			tests.DumpClusterInfoIfSpecFailed(suiteName, []string{foreignNS})
			gomega.Ω(kClient.TearDownNamespace(foreignNS)).To(gomega.Succeed())
		})

		foreignLowPC := schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: "foreign-low-pc-" + common.RandSeq(4)},
			Value:      10,
		}
		ykHighPC := schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: "yk-high-pc-" + common.RandSeq(4)},
			Value:      1000,
		}
		_, err = kClient.CreatePriorityClass(&foreignLowPC)
		gomega.Ω(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() { gomega.Ω(kClient.DeletePriorityClass(foreignLowPC.Name)).To(gomega.Succeed()) })
		_, err = kClient.CreatePriorityClass(&ykHighPC)
		gomega.Ω(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() { gomega.Ω(kClient.DeletePriorityClass(ykHighPC.Name)).To(gomega.Succeed()) })

		// Deploy 3 foreign pods (each ~25% of Worker memory = ~75% occupied, leaving ~25% free):
		// 1 opted-out foreign pod + 2 preemptable foreign pods scheduled by default-scheduler.
		foreignSpecs := []struct {
			name     string
			optedOut k8s.AllowPreemptOpted
		}{
			{"foreign-opted-out", k8s.Deny},
			{"foreign-victim-1", k8s.Allow},
			{"foreign-victim-2", k8s.Allow},
		}
		foreignUIDs := make(map[string]string, len(foreignSpecs))
		for _, spec := range foreignSpecs {
			fObj, podErr := k8s.InitSleepPod(k8s.SleepPodConfig{
				Name:     spec.name,
				NS:       foreignNS,
				Mem:      sleepPodMemLimit2,
				Time:     600,
				Optedout: spec.optedOut,
				Labels:   map[string]string{"app": spec.name},
			})
			gomega.Ω(podErr).NotTo(HaveOccurred())
			fObj.Spec.SchedulerName = v1.DefaultSchedulerName
			fObj.Spec.PriorityClassName = foreignLowPC.Name
			delete(fObj.Labels, "applicationId")

			created, createErr := kClient.CreatePod(fObj, foreignNS)
			gomega.Ω(createErr).NotTo(HaveOccurred())
			foreignUIDs[spec.name] = string(created.UID)
			gomega.Ω(kClient.WaitForPodRunning(foreignNS, spec.name, 60*time.Second)).To(gomega.Succeed())
		}

		ginkgo.By("Waiting for YuniKorn core to track all 3 foreign pods on Worker")
		gomega.Eventually(func() int {
			nodesDAO, nErr := restClient.GetNodes(constants.DefaultPartition)
			if nErr != nil || nodesDAO == nil {
				return 0
			}
			matched := 0
			for _, n := range *nodesDAO {
				if n.NodeID != Worker {
					continue
				}
				for _, fa := range n.ForeignAllocations {
					for _, uid := range foreignUIDs {
						if fa.AllocationKey == uid {
							matched++
						}
					}
				}
			}
			return matched
		}, 30*time.Second, time.Second).Should(gomega.Equal(3))

		// Deploy higher-priority YuniKorn pod needing ~33% of Worker memory (> ~25% free)
		ginkgo.By("Deploying higher-priority YuniKorn pod in root.sandbox1 to trigger foreign pod preemption")
		ykPodObj, err := k8s.InitSleepPod(k8s.SleepPodConfig{
			Name:     "yk-preemptor",
			NS:       dev,
			Mem:      sleepPodMemLimit,
			Time:     600,
			Optedout: k8s.Allow,
			Labels:   map[string]string{"queue": "root.sandbox1"},
		})
		gomega.Ω(err).NotTo(HaveOccurred())
		ykPodObj.Spec.PriorityClassName = ykHighPC.Name
		ykCreated, err := kClient.CreatePod(ykPodObj, dev)
		gomega.Ω(err).NotTo(HaveOccurred())

		gomega.Ω(kClient.WaitForPodRunning(dev, ykCreated.Name, 90*time.Second)).To(gomega.Succeed())

		ginkgo.By("Verifying one preemptable foreign pod was preempted and deleted while opted-out foreign pod remains running")
		fPods, err := kClient.GetPods(foreignNS)
		gomega.Ω(err).NotTo(HaveOccurred())
		runningPreemptable := 0
		optedOutRunning := false
		for _, p := range fPods.Items {
			if p.DeletionTimestamp != nil || p.Status.Phase != v1.PodRunning {
				continue
			}
			if p.Name == "foreign-opted-out" {
				optedOutRunning = true
			} else {
				runningPreemptable++
			}
		}
		gomega.Ω(optedOutRunning).To(gomega.BeTrue(), "opted-out foreign pod must not be preempted")
		gomega.Ω(runningPreemptable).To(gomega.Equal(1), "exactly one preemptable foreign pod should be preempted")

		preemptedVictimName := "foreign-victim-1"
		if kClient.WaitForPodTerminated(foreignNS, "foreign-victim-1", 5*time.Second) != nil {
			preemptedVictimName = "foreign-victim-2"
			gomega.Ω(kClient.WaitForPodTerminated(foreignNS, preemptedVictimName, 60*time.Second)).To(gomega.Succeed())
		}
		gomega.Ω(kClient.WaitForPodEvent(foreignNS, preemptedVictimName, "Preempted", 30*time.Second)).To(gomega.Succeed())

		preemptedUID := foreignUIDs[preemptedVictimName]
		gomega.Eventually(func() bool {
			nodesDAO, nErr := restClient.GetNodes(constants.DefaultPartition)
			if nErr != nil || nodesDAO == nil {
				return false
			}
			for _, n := range *nodesDAO {
				for _, fa := range n.ForeignAllocations {
					if fa.AllocationKey == preemptedUID {
						return false
					}
				}
			}
			return true
		}, 30*time.Second, time.Second).Should(gomega.BeTrue(), "preempted foreign allocation should be removed from YuniKorn core")
	})

	ginkgo.It("Verify_yunikorn_control_plane_pod_not_preempted", func() {
		ginkgo.By("Locating a Worker node hosting a YuniKorn control-plane pod")
		ykPodList, err := kClient.ListPodsByLabelSelector(
			configmanager.YuniKornTestConfig.YkNamespace,
			fmt.Sprintf("%s=%s", constants.LabelApp, constants.YunikornPod),
		)
		gomega.Ω(err).NotTo(HaveOccurred())

		nodeList, err := kClient.GetNodes()
		gomega.Ω(err).NotTo(HaveOccurred())
		computeNodes := make(map[string]bool, len(nodeList.Items))
		for i := range nodeList.Items {
			n := &nodeList.Items[i]
			if !k8s.IsMasterNode(n) && k8s.IsComputeNode(n) {
				computeNodes[n.Name] = true
			}
		}

		var targetYkPod *v1.Pod
		for i := range ykPodList.Items {
			p := &ykPodList.Items[i]
			if p.DeletionTimestamp == nil && p.Status.Phase == v1.PodRunning && computeNodes[p.Spec.NodeName] {
				targetYkPod = p
				break
			}
		}
		gomega.Ω(targetYkPod).NotTo(gomega.BeNil(), "expected at least one running YuniKorn control-plane pod")
		ykNodeName := targetYkPod.Spec.NodeName
		ykPodUID := string(targetYkPod.UID)

		// Untaint ykNodeName temporarily if it was tainted by BeforeSuite so we can schedule a foreign victim on it
		untainted := false
		for _, tn := range nodesToTaint {
			if tn == ykNodeName {
				gomega.Ω(kClient.UntaintNode(ykNodeName, taintKey)).To(gomega.Succeed())
				untainted = true
				break
			}
		}
		if untainted {
			ginkgo.DeferCleanup(func() {
				gomega.Ω(kClient.TaintNode(ykNodeName, taintKey, "value", v1.TaintEffectNoSchedule)).To(gomega.Succeed())
			})
		}

		// Verify core tracks the YuniKorn pod with AllocTypeNonPreemptable and preemptable=false
		var ykNodeAvailMem int64
		gomega.Eventually(func() bool {
			nodesDAO, nErr := restClient.GetNodes(constants.DefaultPartition)
			if nErr != nil || nodesDAO == nil {
				return false
			}
			for _, n := range *nodesDAO {
				if n.NodeID != ykNodeName {
					continue
				}
				ykNodeAvailMem = n.Available["memory"] / (1000 * 1000)
				for _, fa := range n.ForeignAllocations {
					if fa.AllocationKey == ykPodUID {
						return !fa.Preemptable && fa.AllocationTags[siCommon.Foreign] == siCommon.AllocTypeNonPreemptable
					}
				}
			}
			return false
		}, 30*time.Second, time.Second).Should(gomega.BeTrue(),
			"YuniKorn control-plane pod must be tracked in core with AllocTypeNonPreemptable and preemptable=false")
		gomega.Ω(ykNodeAvailMem).To(gomega.BeNumerically(">", 0))

		foreignPodMem := ykNodeAvailMem / 4
		preemptorPodMem := ykNodeAvailMem / 3
		ginkgo.By(fmt.Sprintf("Configuring root.sandbox1 with guaranteed memory %dM", ykNodeAvailMem))
		yunikorn.UpdateCustomConfigMapWrapper(oldConfigMap, "", func(sc *configs.SchedulerConfig) error {
			sc.Partitions[0].PlacementRules = nil
			return common.AddQueue(sc, "default", "root", configs.QueueConfig{
				Name:       "sandbox1",
				Resources:  configs.Resources{Guaranteed: map[string]string{"memory": fmt.Sprintf("%dM", ykNodeAvailMem)}},
				Properties: map[string]string{"preemption.delay": "1s"},
			})
		})

		foreignNS := "foreign-yk-" + common.RandSeq(5)
		_, err = kClient.CreateNamespace(foreignNS, map[string]string{
			constants.AnnotationEnableYuniKorn: constants.False,
		})
		gomega.Ω(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() {
			tests.DumpClusterInfoIfSpecFailed(suiteName, []string{foreignNS})
			gomega.Ω(kClient.TearDownNamespace(foreignNS)).To(gomega.Succeed())
		})

		foreignLowPC := schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: "foreign-yk-low-" + common.RandSeq(4)},
			Value:      10,
		}
		ykHighPC := schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: "yk-preemptor-high-" + common.RandSeq(4)},
			Value:      1000,
		}
		_, err = kClient.CreatePriorityClass(&foreignLowPC)
		gomega.Ω(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() { gomega.Ω(kClient.DeletePriorityClass(foreignLowPC.Name)).To(gomega.Succeed()) })
		_, err = kClient.CreatePriorityClass(&ykHighPC)
		gomega.Ω(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() { gomega.Ω(kClient.DeletePriorityClass(ykHighPC.Name)).To(gomega.Succeed()) })

		// Place 3 opted-out foreign pods on ykNodeName (~75% of available memory).
		// Even though YuniKorn's control-plane pod has priority 0 (< 10) on the same node,
		// core must ignore it because of AllocTypeNonPreemptable and preempt one of the opted-out foreign pods instead.
		foreignUIDs := make(map[string]string, 3)
		for i := 1; i <= 3; i++ {
			fName := fmt.Sprintf("foreign-opted-out-%d", i)
			fObj, podErr := k8s.InitSleepPod(k8s.SleepPodConfig{
				Name:     fName,
				NS:       foreignNS,
				Mem:      foreignPodMem,
				Time:     600,
				Optedout: k8s.Deny,
				Labels:   map[string]string{"app": fName},
			})
			gomega.Ω(podErr).NotTo(HaveOccurred())
			fObj.Spec.SchedulerName = v1.DefaultSchedulerName
			fObj.Spec.PriorityClassName = foreignLowPC.Name
			fObj.Spec.NodeSelector = map[string]string{v1.LabelHostname: ykNodeName}
			delete(fObj.Labels, "applicationId")

			created, createErr := kClient.CreatePod(fObj, foreignNS)
			gomega.Ω(createErr).NotTo(HaveOccurred())
			foreignUIDs[fName] = string(created.UID)
			gomega.Ω(kClient.WaitForPodRunning(foreignNS, fName, 60*time.Second)).To(gomega.Succeed())
		}

		gomega.Eventually(func() int {
			nodesDAO, nErr := restClient.GetNodes(constants.DefaultPartition)
			if nErr != nil || nodesDAO == nil {
				return 0
			}
			matched := 0
			for _, n := range *nodesDAO {
				if n.NodeID != ykNodeName {
					continue
				}
				for _, fa := range n.ForeignAllocations {
					for _, uid := range foreignUIDs {
						if fa.AllocationKey == uid {
							matched++
						}
					}
				}
			}
			return matched
		}, 30*time.Second, time.Second).Should(gomega.Equal(3))

		ginkgo.By("Deploying higher-priority YuniKorn pod pinned to the YuniKorn pod's node")
		ykPodObj, err := k8s.InitSleepPod(k8s.SleepPodConfig{
			Name:     "yk-preemptor-on-yknode",
			NS:       dev,
			Mem:      preemptorPodMem,
			Time:     600,
			Optedout: k8s.Allow,
			Labels:   map[string]string{"queue": "root.sandbox1"},
		})
		gomega.Ω(err).NotTo(HaveOccurred())
		ykPodObj.Spec.PriorityClassName = ykHighPC.Name
		ykPodObj.Spec.NodeSelector = map[string]string{v1.LabelHostname: ykNodeName}
		ykCreated, err := kClient.CreatePod(ykPodObj, dev)
		gomega.Ω(err).NotTo(HaveOccurred())

		gomega.Ω(kClient.WaitForPodRunning(dev, ykCreated.Name, 90*time.Second)).To(gomega.Succeed())

		ginkgo.By("Verifying YuniKorn control-plane pod was NOT preempted and its UID is unchanged")
		currentYkPod, err := kClient.GetPod(targetYkPod.Name, configmanager.YuniKornTestConfig.YkNamespace)
		gomega.Ω(err).NotTo(HaveOccurred())
		gomega.Ω(string(currentYkPod.UID)).To(gomega.Equal(ykPodUID), "YuniKorn control-plane pod must not be recreated/preempted")
		gomega.Ω(currentYkPod.DeletionTimestamp).To(gomega.BeNil())
		gomega.Ω(currentYkPod.Status.Phase).To(gomega.Equal(v1.PodRunning))

		// Verify foreign allocation for YuniKorn pod is still intact in core
		nodesDAO, err := restClient.GetNodes(constants.DefaultPartition)
		gomega.Ω(err).NotTo(HaveOccurred())
		var foundYkForeign *dao.ForeignAllocationDAOInfo
		for _, n := range *nodesDAO {
			if n.NodeID != ykNodeName {
				continue
			}
			for _, fa := range n.ForeignAllocations {
				if fa.AllocationKey == ykPodUID {
					foundYkForeign = fa
					break
				}
			}
		}
		gomega.Ω(foundYkForeign).NotTo(gomega.BeNil(), "YuniKorn control-plane pod must remain in core foreign allocations")
		gomega.Ω(foundYkForeign.Preemptable).To(gomega.BeFalse())
	})

	ginkgo.AfterEach(func() {
		tests.DumpClusterInfoIfSpecFailed(suiteName, []string{dev})

		ginkgo.By("Tear down namespace: " + dev)
		err := kClient.TearDownNamespace(dev)
		Ω(err).NotTo(HaveOccurred())

		// reset config
		ginkgo.By("Restoring YuniKorn configuration")
		yunikorn.RestoreConfigMapWrapper(oldConfigMap)
	})
})

func createSandbox1SleepPodCofigs(cnt, time int, queueName string) []k8s.SleepPodConfig {
	sandbox1Configs := make([]k8s.SleepPodConfig, 0, cnt)
	for i := range cnt {
		sandbox1Configs = append(sandbox1Configs, k8s.SleepPodConfig{Name: fmt.Sprintf("sleepjob%d", i+1), NS: dev, Mem: sleepPodMemLimit, Time: time, Optedout: k8s.Allow, Labels: map[string]string{"queue": queueName}})
	}
	return sandbox1Configs
}
