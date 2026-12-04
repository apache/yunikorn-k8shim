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

package simple_preemptor_test

import (
	"fmt"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	v1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
	tests "github.com/apache/yunikorn-k8shim/test/e2e"
	"github.com/apache/yunikorn-k8shim/test/e2e/framework/helpers/common"
	"github.com/apache/yunikorn-k8shim/test/e2e/framework/helpers/k8s"
	"github.com/apache/yunikorn-k8shim/test/e2e/framework/helpers/yunikorn"
)

var suiteName string
var kClient k8s.KubeCtl
var restClient yunikorn.RClient
var oldConfigMap = new(v1.ConfigMap)

// Nodes
var Worker1 = ""
var Worker2 = ""
var Worker1Res = resource.NewQuantity(8*1000*1000, resource.DecimalSI)
var Worker2Res = resource.NewQuantity(8*1000*1000, resource.DecimalSI)
var sleepPodMemLimit1 int64
var sleepPodMemLimit2 int64
var taintKey = "e2e_test_simple_preemptor"
var nodesToTaint []string

var _ = ginkgo.Describe("SimplePreemptor", func() {
	ginkgo.BeforeEach(func() {
		dev = "dev" + common.RandSeq(5)
		ginkgo.By("create development namespace")
		ns, err := kClient.CreateNamespace(dev, nil)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())
		gomega.Ω(ns.Status.Phase).To(gomega.Equal(v1.NamespaceActive))
	})

	ginkgo.It("Verify_basic_simple_preemption", func() {
		// Use case: Only one pod is running and same pod has been selected as victim
		// Define sleepPod
		sleepPodConfigs := k8s.SleepPodConfig{Name: "sleepjob", NS: dev, Mem: sleepPodMemLimit1 * 2, Time: 600, RequiredNode: Worker1}
		sleepPod2Configs := k8s.SleepPodConfig{Name: "sleepjob2", NS: dev, Mem: sleepPodMemLimit2 * 2, Time: 600}
		sleepPod3Configs := k8s.SleepPodConfig{Name: "sleepjob3", NS: dev, RequiredNode: Worker2, Mem: sleepPodMemLimit2 * 2, Time: 600}

		for _, config := range []k8s.SleepPodConfig{sleepPodConfigs, sleepPod2Configs, sleepPod3Configs} {
			ginkgo.By("Deploy the sleep pod " + config.Name + " to the development namespace")
			sleepObj, podErr := k8s.InitSleepPod(config)
			Ω(podErr).NotTo(gomega.HaveOccurred())
			sleepRespPod, err := kClient.CreatePod(sleepObj, dev)
			gomega.Ω(err).NotTo(gomega.HaveOccurred())

			// Wait for pod to move to running state
			err = kClient.WaitForPodBySelectorRunning(dev,
				fmt.Sprintf("app=%s", sleepRespPod.Labels["app"]),
				60)
			gomega.Ω(err).NotTo(gomega.HaveOccurred())
		}
		// assert sleeppod2 is killed
		err := kClient.WaitForPodEvent(dev, "sleepjob2", "Killing", 60*time.Second)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())
	})

	ginkgo.It("Verify_simple_preemption", func() {
		// Use case: When 3 sleep pods (2 opted out, regular) are running, regular pod should be victim to free up resources for 4th sleep pod
		// Define sleepPod
		sleepPodConfigs := k8s.SleepPodConfig{Name: "sleepjob", NS: dev, Mem: sleepPodMemLimit1, Time: 600, RequiredNode: Worker1}
		sleepPod2Configs := k8s.SleepPodConfig{Name: "sleepjob2", NS: dev, Mem: sleepPodMemLimit1, Time: 600, RequiredNode: Worker1}
		sleepPod3Configs := k8s.SleepPodConfig{Name: "sleepjob3", NS: dev, Mem: sleepPodMemLimit1, Time: 600, RequiredNode: Worker1, AppID: "test01"}

		// add the same AppID to sleepPod3Configs so that sleepPod4Configs is not the originator pod
		sleepPod4Configs := k8s.SleepPodConfig{Name: "sleepjob4", NS: dev, Mem: sleepPodMemLimit2, Time: 600, Optedout: k8s.Allow, AppID: "test01"}
		sleepPod5Configs := k8s.SleepPodConfig{Name: "sleepjob5", NS: dev, Mem: sleepPodMemLimit2, Time: 600, Optedout: k8s.Deny}
		sleepPod6Configs := k8s.SleepPodConfig{Name: "sleepjob6", NS: dev, Mem: sleepPodMemLimit2, Time: 600, Optedout: k8s.Deny}
		sleepPod7Configs := k8s.SleepPodConfig{Name: "sleepjob7", NS: dev, Mem: sleepPodMemLimit2, Time: 600, RequiredNode: Worker2}

		for _, config := range []k8s.SleepPodConfig{sleepPodConfigs, sleepPod2Configs,
			sleepPod3Configs, sleepPod4Configs, sleepPod5Configs, sleepPod6Configs} {
			ginkgo.By("Deploy the sleep pod " + config.Name + " to the development namespace")
			sleepObj, podErr := k8s.InitSleepPod(config)

			Ω(podErr).NotTo(gomega.HaveOccurred())
			sleepRespPod, err := kClient.CreatePod(sleepObj, dev)
			gomega.Ω(err).NotTo(gomega.HaveOccurred())
			// Wait for pod to move to running state
			err = kClient.WaitForPodBySelectorRunning(dev,
				fmt.Sprintf("app=%s", sleepRespPod.Labels["app"]),
				240)
			gomega.Ω(err).NotTo(gomega.HaveOccurred())
		}

		ginkgo.By("Deploy the sleep pod " + sleepPod7Configs.Name + " to the development namespace")
		sleepObj, podErr := k8s.InitSleepPod(sleepPod7Configs)

		Ω(podErr).NotTo(gomega.HaveOccurred())
		sleepRespPod, err := kClient.CreatePod(sleepObj, dev)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())

		// Wait for pod to move to running state
		err = kClient.WaitForPodRunning(dev, sleepRespPod.Name, 1*time.Minute)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())

		// assert sleeppod4 is killed
		err = kClient.WaitForPodEvent(dev, "sleepjob4", "Killing", 60*time.Second)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())

	})

	ginkgo.It("Verify_foreign_pod_required_node_preemption", func() {
		foreignNS := "foreign-" + common.RandSeq(5)
		ginkgo.By("Creating YuniKorn-bypassed namespace for foreign pods: " + foreignNS)
		_, err := kClient.CreateNamespace(foreignNS, map[string]string{
			constants.AnnotationEnableYuniKorn: constants.False,
		})
		gomega.Ω(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(func() {
			tests.DumpClusterInfoIfSpecFailed(suiteName, []string{foreignNS})
			gomega.Ω(kClient.TearDownNamespace(foreignNS)).To(gomega.Succeed())
		})

		foreignLowPC := schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: "foreign-ds-low-" + common.RandSeq(4)},
			Value:      10,
		}
		ykDSHighPC := schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: "yk-ds-high-" + common.RandSeq(4)},
			Value:      1000,
		}
		_, err = kClient.CreatePriorityClass(&foreignLowPC)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(func() { gomega.Ω(kClient.DeletePriorityClass(foreignLowPC.Name)).To(gomega.Succeed()) })
		_, err = kClient.CreatePriorityClass(&ykDSHighPC)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(func() { gomega.Ω(kClient.DeletePriorityClass(ykDSHighPC.Name)).To(gomega.Succeed()) })

		// Occupy Worker1 with 2 opted-out foreign pods and 1 preemptable foreign pod via default-scheduler
		foreignConfigs := []struct {
			name     string
			optedOut k8s.AllowPreemptOpted
		}{
			{"foreign-opted-out-1", k8s.Deny},
			{"foreign-opted-out-2", k8s.Deny},
			{"foreign-victim", k8s.Allow},
		}
		var victimUID string
		for _, cfg := range foreignConfigs {
			fPod, podErr := k8s.InitSleepPod(k8s.SleepPodConfig{
				Name:     cfg.name,
				NS:       foreignNS,
				Mem:      sleepPodMemLimit1,
				Time:     600,
				Optedout: cfg.optedOut,
				Labels:   map[string]string{"app": cfg.name},
			})
			gomega.Ω(podErr).NotTo(gomega.HaveOccurred())
			fPod.Spec.SchedulerName = v1.DefaultSchedulerName
			fPod.Spec.PriorityClassName = foreignLowPC.Name
			fPod.Spec.NodeSelector = map[string]string{v1.LabelHostname: Worker1}
			delete(fPod.Labels, "applicationId")

			created, createErr := kClient.CreatePod(fPod, foreignNS)
			gomega.Ω(createErr).NotTo(gomega.HaveOccurred())
			if cfg.name == "foreign-victim" {
				victimUID = string(created.UID)
			}
			gomega.Ω(kClient.WaitForPodRunning(foreignNS, cfg.name, 60*time.Second)).To(gomega.Succeed())
		}

		ginkgo.By("Waiting for YuniKorn core to track foreign-victim on Worker1")
		gomega.Eventually(func() bool {
			nodesDAO, nErr := restClient.GetNodes(constants.DefaultPartition)
			if nErr != nil || nodesDAO == nil {
				return false
			}
			for _, n := range *nodesDAO {
				if n.NodeID != Worker1 {
					continue
				}
				for _, fa := range n.ForeignAllocations {
					if fa.AllocationKey == victimUID {
						return true
					}
				}
			}
			return false
		}, 30*time.Second, time.Second).Should(gomega.BeTrue())

		ginkgo.By("Deploying higher-priority YuniKorn required-node pod targeting Worker1")
		dsPodObj, podErr := k8s.InitSleepPod(k8s.SleepPodConfig{
			Name:         "yk-required-node-pod",
			NS:           dev,
			Mem:          sleepPodMemLimit1,
			Time:         600,
			RequiredNode: Worker1,
		})
		gomega.Ω(podErr).NotTo(gomega.HaveOccurred())
		dsPodObj.Spec.PriorityClassName = ykDSHighPC.Name
		dsCreated, err := kClient.CreatePod(dsPodObj, dev)
		gomega.Ω(err).NotTo(gomega.HaveOccurred())

		gomega.Ω(kClient.WaitForPodRunning(dev, dsCreated.Name, 60*time.Second)).To(gomega.Succeed())

		ginkgo.By("Verifying foreign-victim was preempted and deleted while opted-out foreign pods remain running")
		gomega.Ω(kClient.WaitForPodEvent(foreignNS, "foreign-victim", "Preempted", 60*time.Second)).To(gomega.Succeed())
		gomega.Ω(kClient.WaitForPodTerminated(foreignNS, "foreign-victim", 60*time.Second)).To(gomega.Succeed())

		for _, kept := range []string{"foreign-opted-out-1", "foreign-opted-out-2"} {
			keptPod, getErr := kClient.GetPod(kept, foreignNS)
			gomega.Ω(getErr).NotTo(gomega.HaveOccurred())
			gomega.Ω(keptPod.DeletionTimestamp).To(gomega.BeNil())
			gomega.Ω(keptPod.Status.Phase).To(gomega.Equal(v1.PodRunning))
		}

		gomega.Eventually(func() bool {
			nodesDAO, nErr := restClient.GetNodes(constants.DefaultPartition)
			if nErr != nil || nodesDAO == nil {
				return false
			}
			for _, n := range *nodesDAO {
				for _, fa := range n.ForeignAllocations {
					if fa.AllocationKey == victimUID {
						return false
					}
				}
			}
			return true
		}, 30*time.Second, time.Second).Should(gomega.BeTrue(), "preempted foreign allocation should be removed from YuniKorn core")
	})

	ginkgo.AfterEach(func() {
		tests.DumpClusterInfoIfSpecFailed(suiteName, []string{dev})
		ginkgo.By("Tearing down namespace: " + dev)
		err := kClient.TearDownNamespace(dev)
		Ω(err).NotTo(gomega.HaveOccurred())
	})
})
