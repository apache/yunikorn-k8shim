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

package support

import (
	"errors"

	fwk "k8s.io/kube-scheduler/framework"

	"github.com/apache/yunikorn-k8shim/pkg/cache/external"
)

type nodeInfoListerImpl struct {
	cache *external.SchedulerCache
}

func (n nodeInfoListerImpl) List() ([]fwk.NodeInfo, error) {
	return n.cache.GetSnapshot().GetNodesInfo(), nil
}

func (n nodeInfoListerImpl) HavePodsWithAffinityList() ([]fwk.NodeInfo, error) {
	return n.cache.GetSnapshot().GetNodesInfoPodsWithAffinity(), nil
}

func (n nodeInfoListerImpl) HavePodsWithRequiredAntiAffinityList() ([]fwk.NodeInfo, error) {
	return n.cache.GetSnapshot().GetNodesInfoPodsWithReqAntiAffinity(), nil
}

func (n *nodeInfoListerImpl) HavePodsWithRequiredNonHostScopedAntiAffinityList() ([]fwk.NodeInfo, error) {
	return n.cache.GetSnapshot().GetNodesInfoPodsWithRequiredNonHostScopedAntiAffinity(), nil
}

func (n nodeInfoListerImpl) Get(nodeName string) (fwk.NodeInfo, error) {
	node := n.cache.GetSnapshot().GetNode(nodeName)
	if node == nil {
		return nil, errors.New("node not found")
	}
	return node, nil
}

var _ fwk.NodeInfoLister = &nodeInfoListerImpl{}

// NewNodeInfoLister returns a new NodeInfoLister which reads from the scheduler cache's
// immutable CacheSnapshot without requiring callers to hold the scheduler cache lock.
func NewNodeInfoLister(cache *external.SchedulerCache) fwk.NodeInfoLister {
	nl := &nodeInfoListerImpl{
		cache: cache,
	}
	return nl
}
