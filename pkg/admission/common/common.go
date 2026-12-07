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
	"errors"

	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
	siCommon "github.com/apache/yunikorn-scheduler-interface/lib/go/common"
)

var ErrorUnsupportedKind = errors.New("unsupported object kind")

const (
	UserInfoAnnotation = siCommon.DomainYuniKorn + "user.info"
	// RequestReadLimit for http request body size: 1.5Mb per object + overhead, update call has both old and new object.
	// must be int64, calculation only works for specific multipliers
	RequestReadLimit                = int64(3.5 * 1024 * 1024)
	YunikornPod                     = constants.YunikornPod
	AdmissionReviewAPIVersion       = "admission.k8s.io/v1"
	AdmissionReviewKind             = "AdmissionReview"
	SchedulerValidateConfURLPattern = "http://%s/ws/v1/validate-conf"
	MutateURL                       = "/mutate"
	ValidateConfURL                 = "/validate-conf"
	ContentTypeHeader               = "Content-Type"
	JsonType                        = "application/json"
	TextType                        = "text/plain"
	PodResizeSubResource            = "resize"
)

type PatchOperation struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	Value any    `json:"value,omitempty"`
}
