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

package admission

import (
	"maps"
	"reflect"

	"go.uber.org/zap"
	v1 "k8s.io/api/core/v1"

	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
	"github.com/apache/yunikorn-k8shim/pkg/common/utils"
	"github.com/apache/yunikorn-k8shim/pkg/log"
)

func updatePodLabel(pod *v1.Pod, namespace string, generateUniqueAppIds bool) map[string]string {
	result := make(map[string]string)
	maps.Copy(result, pod.Labels)

	if utils.GetApplicationIDValue(pod) == "" {
		// if app id not exist, generate one
		// for each namespace, we group unnamed pods to one single app - if GenerateUniqueAppId is not set
		// if GenerateUniqueAppId:
		//		application ID convention: ${NAMESPACE}-${POD_UID}
		// else
		// 		application ID convention: ${AUTO_GEN_PREFIX}-${NAMESPACE}-${AUTO_GEN_SUFFIX}
		generatedID := utils.GenerateApplicationID(namespace, generateUniqueAppIds, string(pod.UID))
		result[constants.CanonicalLabelApplicationID] = generatedID
	}

	return result
}

func updatePodAnnotation(pod *v1.Pod, key string, value string) map[string]string {
	result := make(map[string]string)
	maps.Copy(result, pod.Annotations)
	result[key] = value
	return result
}

func convert2Namespace(obj any) *v1.Namespace {
	if nameSpace, ok := obj.(*v1.Namespace); ok {
		return nameSpace
	}
	log.Log(log.AdmissionUtils).Warn("cannot convert to *v1.Namespace", zap.Stringer("type", reflect.TypeOf(obj)))
	return nil
}

// changedAppID returns true if the application ID has changed in an update
func changedAppID(oldPod, newPod *v1.Pod) bool {
	oldID := getApplicationIDValue(oldPod.Labels, oldPod.Annotations)
	newID := getApplicationIDValue(newPod.Labels, newPod.Annotations)

	return oldID != newID
}

// getApplicationIDValue retrieves the application ID from the pod based on the predefined order
// Application ID can be defined in multiple places
// The application ID is determined by the following order.
// 1. Label: constants.CanonicalLabelApplicationID
// 2. Annotation: constants.AnnotationApplicationID
// 3. Label: constants.LabelApplicationID
// 4. Label: constants.SparkLabelAppID
func getApplicationIDValue(labels, annotations map[string]string) string {
	appID := labels[constants.CanonicalLabelApplicationID]

	if appID == "" {
		appID = annotations[constants.AnnotationApplicationID]
	}
	if appID == "" {
		appID = labels[constants.LabelApplicationID]
	}
	if appID == "" {
		appID = labels[constants.SparkLabelAppID]
	}
	return appID
}

func isScheduledByYuniKorn(pod *v1.Pod) bool {
	return pod.Spec.SchedulerName == constants.SchedulerName
}
