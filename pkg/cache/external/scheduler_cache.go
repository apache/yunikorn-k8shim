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
	"fmt"
	"sync/atomic"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	v1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	storageV1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/volumebinding"

	"github.com/apache/yunikorn-k8shim/pkg/client"
	"github.com/apache/yunikorn-k8shim/pkg/common/utils"
	"github.com/apache/yunikorn-k8shim/pkg/locking"
	"github.com/apache/yunikorn-k8shim/pkg/log"
)

// SchedulerCache maintains some critical information about nodes and pods used for scheduling.
// Nodes are cached in the form of de-scheduler nodeInfo. Instead of re-creating all nodes info from scratch,
// we replicate nodes info from de-scheduler, in order to re-use predicates functions.
type SchedulerCache struct {
	nodesMap       map[string]*framework.NodeInfo // node name to NodeInfo map
	podsMap        map[string]*v1.Pod
	pcMap          map[string]*schedulingv1.PriorityClass
	assignedPods   map[string]string  // map of pods to the node they are currently assigned to
	assumedPods    map[string]bool    // map of assumed pods, value indicates if pod volumes are all bound
	orphanedPods   map[string]*v1.Pod // map of orphaned pods, keyed by pod UID
	pvcRefCounts   map[string]map[string]int
	podsCycleState map[string]*framework.CycleState     // map of pods to the cycle state
	podVolumes     map[string]*volumebinding.PodVolumes // map of pods to the volumes assumed for them
	lock           locking.RWMutex
	clients        *client.Clients // client APIs
	klogger        klog.Logger

	// Pending adoptions belong to a specific node instance, even when names are reused.
	registeringNodes map[*framework.NodeInfo][]*v1.Pod

	// cached data, re-calculated on demand from nodesMap. The predicate shared lister populates
	// these while holding the read lock, so they are published atomically: concurrent predicate
	// checks would otherwise write the same field at the same time.
	nodesInfo                                          atomic.Pointer[[]fwk.NodeInfo]
	nodesInfoPodsWithAffinity                          atomic.Pointer[[]fwk.NodeInfo]
	nodesInfoPodsWithReqAntiAffinity                   atomic.Pointer[[]fwk.NodeInfo]
	nodesInfoPodsWithRequiredNonHostScopedAntiAffinity atomic.Pointer[[]fwk.NodeInfo]
}

func NewSchedulerCache(clients *client.Clients) *SchedulerCache {
	cache := &SchedulerCache{
		nodesMap:       make(map[string]*framework.NodeInfo),
		podsMap:        make(map[string]*v1.Pod),
		pcMap:          make(map[string]*schedulingv1.PriorityClass),
		assignedPods:   make(map[string]string),
		assumedPods:    make(map[string]bool),
		orphanedPods:   make(map[string]*v1.Pod),
		pvcRefCounts:   make(map[string]map[string]int),
		podsCycleState: make(map[string]*framework.CycleState),
		podVolumes:     make(map[string]*volumebinding.PodVolumes),
		clients:        clients,
		klogger:        klog.NewKlogr(),

		registeringNodes: make(map[*framework.NodeInfo][]*v1.Pod),
	}
	return cache
}

// GetNodesInfoMap returns a reference to the internal node map. This is explicitly for the use of the predicate
// shared lister and requires that the scheduler cache lock be held while accessing.
func (cache *SchedulerCache) GetNodesInfoMap() map[string]*framework.NodeInfo {
	return cache.nodesMap
}

// GetNodesInfo returns a (possibly cached) list of nodes. This is explicitly for the use of the predicate
// shared lister and requires that the scheduler cache lock be held while accessing.
func (cache *SchedulerCache) GetNodesInfo() []fwk.NodeInfo {
	if cached := cache.nodesInfo.Load(); cached != nil {
		return *cached
	}

	nodeList := make([]fwk.NodeInfo, 0, len(cache.nodesMap))
	for _, node := range cache.nodesMap {
		nodeList = append(nodeList, node)
	}
	cache.nodesInfo.Store(&nodeList)

	return nodeList
}

// GetNodesInfoPodsWithAffinity returns a (possibly cached) list of nodes which contain pods with affinity.
// This is explicitly for the use of the predicate shared lister and requires that the scheduler cache lock
// be held while accessing.
func (cache *SchedulerCache) GetNodesInfoPodsWithAffinity() []fwk.NodeInfo {
	if cached := cache.nodesInfoPodsWithAffinity.Load(); cached != nil {
		return *cached
	}

	nodeList := make([]fwk.NodeInfo, 0, len(cache.nodesMap))
	for _, node := range cache.nodesMap {
		if len(node.PodsWithAffinity) > 0 {
			nodeList = append(nodeList, node)
		}
	}
	cache.nodesInfoPodsWithAffinity.Store(&nodeList)

	return nodeList
}

// GetNodesInfoPodsWithReqAntiAffinity returns a (possibly cached) list of nodes which contain pods with required anti-affinity.
// This is explicitly for the use of the predicate shared lister and requires that the scheduler cache lock
// be held while accessing.
func (cache *SchedulerCache) GetNodesInfoPodsWithReqAntiAffinity() []fwk.NodeInfo {
	if cached := cache.nodesInfoPodsWithReqAntiAffinity.Load(); cached != nil {
		return *cached
	}
	nodeList := make([]fwk.NodeInfo, 0, len(cache.nodesMap))
	for _, node := range cache.nodesMap {
		if len(node.PodsWithRequiredAntiAffinity) > 0 {
			nodeList = append(nodeList, node)
		}
	}
	cache.nodesInfoPodsWithReqAntiAffinity.Store(&nodeList)

	return nodeList
}

// invalidateAffinityLists drops the cached affinity node lists only when a node crosses the
// boundary between holding zero and some pods with (anti-)affinity: membership of the lists is
// "which nodes have such a pod", so adding or removing a non-first/non-last pod leaves it unchanged.
func (cache *SchedulerCache) invalidateAffinityLists(nodeInfo *framework.NodeInfo, affinityBefore, antiAffinityBefore, nonHostAntiAffinityBefore int) {
	if (affinityBefore == 0) != (len(nodeInfo.PodsWithAffinity) == 0) {
		cache.nodesInfoPodsWithAffinity.Store(nil)
	}
	if (antiAffinityBefore == 0) != (len(nodeInfo.PodsWithRequiredAntiAffinity) == 0) {
		cache.nodesInfoPodsWithReqAntiAffinity.Store(nil)
	}
	if (nonHostAntiAffinityBefore == 0) != (len(nodeInfo.PodsWithRequiredNonHostScopedAntiAffinity) == 0) {
		cache.nodesInfoPodsWithRequiredNonHostScopedAntiAffinity.Store(nil)
	}
}

// GetNodesInfoPodsWithRequiredNonHostScopedAntiAffinity returns a (possibly cached) list of nodes which contain pods with required non host scoped anti-affinity.
// This is explicitly for the use of the predicate shared lister and requires that the scheduler cache lock
// be held while accessing.
func (cache *SchedulerCache) GetNodesInfoPodsWithRequiredNonHostScopedAntiAffinity() []fwk.NodeInfo {
	if cached := cache.nodesInfoPodsWithRequiredNonHostScopedAntiAffinity.Load(); cached != nil {
		return *cached
	}
	nodeList := make([]fwk.NodeInfo, 0, len(cache.nodesMap))
	for _, node := range cache.nodesMap {
		if len(node.PodsWithRequiredNonHostScopedAntiAffinity) > 0 {
			nodeList = append(nodeList, node)
		}
	}
	cache.nodesInfoPodsWithRequiredNonHostScopedAntiAffinity.Store(&nodeList)
	return nodeList
}

func (cache *SchedulerCache) LockForReads() {
	cache.lock.RLock()
}

func (cache *SchedulerCache) UnlockForReads() {
	cache.lock.RUnlock()
}

func (cache *SchedulerCache) LockForWrites() {
	cache.lock.Lock()
}

func (cache *SchedulerCache) UnlockForWrites() {
	cache.lock.Unlock()
}

func (cache *SchedulerCache) GetNode(name string) *framework.NodeInfo {
	cache.lock.RLock()
	defer cache.lock.RUnlock()
	if n, ok := cache.nodesMap[name]; ok {
		return n
	}
	return nil
}

// UpdateNode updates the given node in the cache and returns the previous node if it exists
func (cache *SchedulerCache) UpdateNode(node *v1.Node) (*v1.Node, []*v1.Pod) {
	cache.lock.Lock()
	defer cache.lock.Unlock()
	return cache.updateNode(node)
}

// StartNodeRegistration publishes a new node and its pending adoptions together.
// Existing nodes keep their registration state.
func (cache *SchedulerCache) StartNodeRegistration(node *v1.Node) (*v1.Node, *framework.NodeInfo) {
	cache.lock.Lock()
	defer cache.lock.Unlock()
	previous, adopted := cache.updateNode(node)
	info := cache.nodesMap[node.Name]
	if previous == nil {
		cache.registeringNodes[info] = adopted
	}
	return previous, info
}

// FinishNodeRegistration returns all pods adopted during this registration,
// including binds completed while waiting for the core to accept the node.
func (cache *SchedulerCache) FinishNodeRegistration(info *framework.NodeInfo) []*v1.Pod {
	cache.lock.Lock()
	defer cache.lock.Unlock()
	pods := cache.registeringNodes[info]
	delete(cache.registeringNodes, info)
	return pods
}

func (cache *SchedulerCache) IsNodeRegistered(name string) bool {
	cache.lock.RLock()
	defer cache.lock.RUnlock()
	info := cache.nodesMap[name]
	_, registering := cache.registeringNodes[info]
	return info != nil && !registering
}

func (cache *SchedulerCache) updateNode(node *v1.Node) (*v1.Node, []*v1.Pod) {
	cache.dumpState("UpdateNode.Pre")
	defer cache.dumpState("UpdateNode.Post")
	var prevNode *v1.Node
	adopted := make([]*v1.Pod, 0)

	nodeInfo, ok := cache.nodesMap[node.Name]
	if !ok {
		log.Log(log.ShimCacheExternal).Debug("Adding node to cache", zap.String("nodeName", node.Name))
		nodeInfo = framework.NewNodeInfo()
		cache.nodesMap[node.Name] = nodeInfo
		cache.nodesInfo.Store(nil)
		nodeInfo.SetNode(node)

		// look for orphaned pods to adopt
		for _, pod := range cache.orphanedPods {
			if pod.Spec.NodeName == node.Name {
				if cache.updatePod(pod) {
					adopted = append(adopted, pod)
				}
			}
		}
	} else {
		log.Log(log.ShimCacheExternal).Debug("Updating node in cache", zap.String("nodeName", node.Name))
		prevNode = nodeInfo.Node()
		nodeInfo.SetNode(node)
	}

	// affinity lists only depend on pod membership: adopted pods are handled by updatePod and
	// SetNode does not change which pods a node holds, so there is nothing to invalidate here
	cache.updatePVCRefCounts(nodeInfo, false)

	return prevNode, adopted
}

func (cache *SchedulerCache) RemoveNode(node *v1.Node) (*v1.Node, []*v1.Pod) {
	cache.lock.Lock()
	defer cache.lock.Unlock()
	cache.dumpState("RemoveNode.Pre")
	defer cache.dumpState("RemoveNode.Post")

	return cache.removeNode(node)
}

func (cache *SchedulerCache) removeNode(node *v1.Node) (*v1.Node, []*v1.Pod) {
	orphans := make([]*v1.Pod, 0)
	nodeInfo, ok := cache.nodesMap[node.Name]
	if !ok {
		log.Log(log.ShimCacheExternal).Debug("Attempted to remove non-existent node", zap.String("nodeName", node.Name))
		return nil, nil
	}
	result := nodeInfo.Node()

	for _, fwkPod := range nodeInfo.Pods {
		pod := fwkPod.GetPod()
		key := string(pod.UID)
		// a pod that is still assumed was never bound to the node: the node name it carries was set
		// by the shim when the pod was assumed, it is not an assignment made by the cluster
		revert := cache.isAssumedPod(key)
		delete(cache.assignedPods, key)
		delete(cache.assumedPods, key)
		if revert {
			// the assumed node is gone before the bind completed, revert the assignment instead of
			// orphaning the pod: an orphan is adopted again when the node comes back and the pod
			// would be recovered as an existing allocation for a bind that never happened. The pod
			// is just pending again and is scheduled on whatever node is available.
			// Copy before updating, the pod is shared with the pods map and can be owned by the
			// informer cache.
			unassigned := pod.DeepCopy()
			unassigned.Spec.NodeName = ""
			cache.podsMap[key] = unassigned
			continue
		}
		cache.orphanedPods[key] = pod
		orphans = append(orphans, pod)
	}

	log.Log(log.ShimCacheExternal).Debug("Removing node from cache", zap.String("nodeName", node.Name))
	delete(cache.nodesMap, node.Name)
	cache.nodesInfo.Store(nil)
	// the node drops out of the cached lists only if it actually held affinity pods
	if len(nodeInfo.PodsWithAffinity) > 0 {
		cache.nodesInfoPodsWithAffinity.Store(nil)
	}
	if len(nodeInfo.PodsWithRequiredAntiAffinity) > 0 {
		cache.nodesInfoPodsWithReqAntiAffinity.Store(nil)
	}
	if len(nodeInfo.PodsWithRequiredNonHostScopedAntiAffinity) > 0 {
		cache.nodesInfoPodsWithRequiredNonHostScopedAntiAffinity.Store(nil)
	}
	cache.updatePVCRefCounts(nodeInfo, true)

	return result, orphans
}

func (cache *SchedulerCache) GetPriorityClass(name string) *schedulingv1.PriorityClass {
	cache.lock.RLock()
	defer cache.lock.RUnlock()

	if n, ok := cache.pcMap[name]; ok {
		return n
	}
	return nil
}

func (cache *SchedulerCache) UpdatePriorityClass(priorityClass *schedulingv1.PriorityClass) {
	cache.lock.Lock()
	defer cache.lock.Unlock()
	cache.dumpState("UpdatePriorityClass.Pre")
	defer cache.dumpState("UpdatePriorityClass.Post")

	cache.updatePriorityClass(priorityClass)
}

func (cache *SchedulerCache) updatePriorityClass(priorityClass *schedulingv1.PriorityClass) {
	_, ok := cache.pcMap[priorityClass.Name]
	if !ok {
		log.Log(log.ShimCacheExternal).Debug("Adding priorityClass to cache", zap.String("name", priorityClass.Name))
	} else {
		log.Log(log.ShimCacheExternal).Debug("Updating priorityClass in cache", zap.String("name", priorityClass.Name))
	}
	cache.pcMap[priorityClass.Name] = priorityClass
}

func (cache *SchedulerCache) RemovePriorityClass(priorityClass *schedulingv1.PriorityClass) {
	cache.lock.Lock()
	defer cache.lock.Unlock()
	cache.dumpState("RemovePriorityClass.Pre")
	defer cache.dumpState("RemovePriorityClass.Post")

	cache.removePriorityClass(priorityClass)
}

func (cache *SchedulerCache) removePriorityClass(priorityClass *schedulingv1.PriorityClass) {
	log.Log(log.ShimCacheExternal).Debug("Removing priorityClass from cache", zap.String("name", priorityClass.Name))
	delete(cache.pcMap, priorityClass.Name)
}

// IsAssumedPod returns if pod is assumed in cache, avoid nil
func (cache *SchedulerCache) IsAssumedPod(podKey string) bool {
	cache.lock.RLock()
	defer cache.lock.RUnlock()
	return cache.isAssumedPod(podKey)
}

func (cache *SchedulerCache) isAssumedPod(podKey string) bool {
	_, ok := cache.assumedPods[podKey]
	return ok
}

func (cache *SchedulerCache) ArePodVolumesAllBound(podKey string) bool {
	cache.lock.RLock()
	defer cache.lock.RUnlock()
	return cache.assumedPods[podKey]
}

// UpdatePod updates a pod in the cache
func (cache *SchedulerCache) UpdatePod(newPod *v1.Pod) bool {
	cache.lock.Lock()
	defer cache.lock.Unlock()
	cache.dumpState("UpdatePod.Pre")
	defer cache.dumpState("UpdatePod.Post")
	// Bind may finish after the task accepted an older, unassigned update.
	// Preserve the cached assignment for the same UID. Explicit rollbacks
	// use updatePod directly and must still clear it.
	if !utils.IsAssignedPod(newPod) {
		if current := cache.podsMap[string(newPod.UID)]; current != nil && utils.IsAssignedPod(current) {
			newPod = newPod.DeepCopy()
			newPod.Spec.NodeName = current.Spec.NodeName
		}
	}
	return cache.updatePod(newPod)
}

func (cache *SchedulerCache) updatePod(pod *v1.Pod) bool {
	key := string(pod.UID)
	result := true

	currState, ok := cache.podsMap[key]
	if ok {
		// remove current version of pod
		delete(cache.podsMap, key)
		delete(cache.orphanedPods, key)
		nodeName, ok := cache.assignedPods[key]
		if ok {
			nodeInfo, ok := cache.nodesMap[nodeName]
			if ok {
				affinityBefore := len(nodeInfo.PodsWithAffinity)
				antiAffinityBefore := len(nodeInfo.PodsWithRequiredAntiAffinity)
				nonHostAntiAffinityBefore := len(nodeInfo.PodsWithRequiredNonHostScopedAntiAffinity)
				if err := nodeInfo.RemovePod(cache.klogger, currState); err != nil {
					log.Log(log.ShimCacheExternal).Warn("BUG: Failed to remove pod from node",
						zap.String("podName", currState.Name),
						zap.String("nodeName", nodeName),
						zap.Error(err))
				}
				cache.updatePVCRefCounts(nodeInfo, false)
				cache.invalidateAffinityLists(nodeInfo, affinityBefore, antiAffinityBefore, nonHostAntiAffinityBefore)
			}
		}
		delete(cache.assignedPods, key)
	}

	if utils.IsPodRunning(pod) || utils.IsPodTerminated(pod) {
		// delete all assumed state from cache, as pod has now been bound
		delete(cache.assumedPods, key)
	}

	if utils.IsAssignedPod(pod) && !utils.IsPodTerminated(pod) {
		// assign to node
		nodeInfo, ok := cache.nodesMap[pod.Spec.NodeName]
		if !ok {
			// node doesn't exist, so this is an orphaned pod
			log.Log(log.ShimCacheExternal).Info("Marking pod as orphan (required node not present)",
				zap.String("namespace", pod.Namespace),
				zap.String("podName", pod.Name),
				zap.String("nodeName", pod.Spec.NodeName))
			cache.orphanedPods[key] = pod
			result = false
		} else {
			affinityBefore := len(nodeInfo.PodsWithAffinity)
			antiAffinityBefore := len(nodeInfo.PodsWithRequiredAntiAffinity)
			nonHostAntiAffinityBefore := len(nodeInfo.PodsWithRequiredNonHostScopedAntiAffinity)
			nodeInfo.AddPod(pod)
			cache.assignedPods[key] = pod.Spec.NodeName
			cache.invalidateAffinityLists(nodeInfo, affinityBefore, antiAffinityBefore, nonHostAntiAffinityBefore)
			cache.updatePVCRefCounts(nodeInfo, false)
		}
	}

	// if pod is not in a terminal state, add it back into cache
	if !utils.IsPodTerminated(pod) {
		log.Log(log.ShimCacheExternal).Debug("Putting pod in cache", zap.String("podName", pod.Name), zap.String("podKey", key))
		cache.podsMap[key] = pod
	} else {
		log.Log(log.ShimCacheExternal).Debug("Removing terminated pod from cache", zap.String("podName", pod.Name), zap.String("podKey", key))
		delete(cache.podsMap, key)
		delete(cache.assignedPods, key)
		delete(cache.assumedPods, key)
		delete(cache.orphanedPods, key)
		delete(cache.podsCycleState, key)
	}

	return result
}

// RemovePod removes a pod from the cache
func (cache *SchedulerCache) RemovePod(pod *v1.Pod) {
	cache.lock.Lock()
	defer cache.lock.Unlock()
	cache.dumpState("RemovePod.Pre")
	defer cache.dumpState("RemovePod.Post")
	cache.removePod(pod)
}

func (cache *SchedulerCache) removePod(pod *v1.Pod) {
	key := string(pod.UID)
	log.Log(log.ShimCacheExternal).Debug("Removing deleted pod from cache", zap.String("podName", pod.Name), zap.String("podKey", key))
	nodeName, ok := cache.assignedPods[key]
	if ok {
		nodeInfo, ok := cache.nodesMap[nodeName]
		if ok {
			affinityBefore := len(nodeInfo.PodsWithAffinity)
			antiAffinityBefore := len(nodeInfo.PodsWithRequiredAntiAffinity)
			nonHostAntiAffinityBefore := len(nodeInfo.PodsWithRequiredNonHostScopedAntiAffinity)
			if err := nodeInfo.RemovePod(cache.klogger, pod); err != nil {
				log.Log(log.ShimCacheExternal).Warn("BUG: Failed to remove pod from node",
					zap.String("podName", pod.Name),
					zap.String("nodeName", nodeName),
					zap.Error(err))
			}
			cache.invalidateAffinityLists(nodeInfo, affinityBefore, antiAffinityBefore, nonHostAntiAffinityBefore)
		}
		cache.updatePVCRefCounts(nodeInfo, false)
	}
	delete(cache.podsMap, key)
	delete(cache.assignedPods, key)
	delete(cache.assumedPods, key)
	delete(cache.orphanedPods, key)
	delete(cache.podsCycleState, key)
}

func (cache *SchedulerCache) GetPod(uid string) *v1.Pod {
	cache.lock.RLock()
	defer cache.lock.RUnlock()
	return cache.GetPodNoLock(uid)
}

func (cache *SchedulerCache) IsPodOrphaned(uid string) bool {
	cache.lock.RLock()
	defer cache.lock.RUnlock()
	_, ok := cache.orphanedPods[uid]
	return ok
}

func (cache *SchedulerCache) GetPodNoLock(uid string) *v1.Pod {
	if pod, ok := cache.podsMap[uid]; ok {
		return pod
	}
	return nil
}

func (cache *SchedulerCache) AssumePod(pod *v1.Pod, allBound bool) {
	cache.lock.Lock()
	defer cache.lock.Unlock()
	cache.dumpState("AssumePod.Pre")
	defer cache.dumpState("AssumePod.Post")
	cache.assumePod(pod, allBound)
}

func (cache *SchedulerCache) assumePod(pod *v1.Pod, allBound bool) {
	key := string(pod.UID)

	log.Log(log.ShimCacheExternal).Debug("Adding assumed pod to cache",
		zap.String("podName", pod.Name),
		zap.String("podKey", key),
		zap.String("node", pod.Spec.NodeName),
		zap.Bool("allBound", allBound))
	cache.updatePod(pod)
	cache.assumedPods[key] = allBound
}

// FinishBinding confirms a successful bind without waiting for the next pod update.
// If the node was removed during the bind, the assumption has already been reverted.
// Cache it as an orphan if the node is gone. Only return a replacement
// that has already finished registration and needs immediate restoration.
func (cache *SchedulerCache) FinishBinding(key, node string) *framework.NodeInfo {
	cache.lock.Lock()
	defer cache.lock.Unlock()

	pod := cache.podsMap[key]
	if pod == nil {
		return nil
	}
	if pod.Spec.NodeName == node {
		delete(cache.assumedPods, key)
	} else if !utils.IsAssignedPod(pod) {
		bound := pod.DeepCopy()
		bound.Spec.NodeName = node
		cache.updatePod(bound)
		info := cache.nodesMap[node]
		if pending, registering := cache.registeringNodes[info]; registering {
			// Record the bind before registration can drain the adoption list.
			cache.registeringNodes[info] = append(pending, bound)
			return nil
		}
		return info
	}
	return nil
}

func (cache *SchedulerCache) ForgetPod(pod *v1.Pod) {
	cache.lock.Lock()
	defer cache.lock.Unlock()
	cache.dumpState("ForgetPod.Pre")
	defer cache.dumpState("ForgetPod.Post")

	cache.forgetPod(pod)
}

func (cache *SchedulerCache) forgetPod(pod *v1.Pod) {
	key := string(pod.UID)

	log.Log(log.ShimCacheExternal).Debug("Removing assumed pod from cache",
		zap.String("podName", pod.Name),
		zap.String("podKey", key))

	// A bind can finish between looking up the pod and forgetting it.
	// Only roll back a live assumption, using the current cached pod.
	if !cache.isAssumedPod(key) {
		return
	}
	delete(cache.assumedPods, key)
	if current := cache.podsMap[key]; current != nil && utils.IsAssignedPod(current) {
		unassigned := current.DeepCopy()
		unassigned.Spec.NodeName = ""
		cache.updatePod(unassigned)
	}
}

// Implement k8s.io/client-go/listers/core/v1#PodLister interface
func (cache *SchedulerCache) List(selector labels.Selector) ([]*v1.Pod, error) {
	cache.lock.RLock()
	defer cache.lock.RUnlock()
	maxSize := 0
	for _, nodeInfo := range cache.nodesMap {
		maxSize += len(nodeInfo.Pods)
	}
	pods := make([]*v1.Pod, 0, maxSize)
	for _, nodeInfo := range cache.nodesMap {
		for _, fwkPod := range nodeInfo.Pods {
			pod := fwkPod.GetPod()
			if selector.Matches(labels.Set(pod.Labels)) {
				pods = append(pods, pod)
			}
		}
	}
	return pods, nil
}

// Implement scheduler/algorithm/predicates/predicates.go#NodeInfo interface
func (cache *SchedulerCache) GetNodeInfo(nodeName string) (*v1.Node, error) {
	cache.lock.RLock()
	defer cache.lock.RUnlock()

	if nodeInfo, ok := cache.nodesMap[nodeName]; ok {
		return nodeInfo.Node(), nil
	}
	return nil, fmt.Errorf("node %s is not found", nodeName)
}

// Implement scheduler/algorithm/predicates/predicates.go#StorageClassInfo interface
func (cache *SchedulerCache) GetStorageClassInfo(className string) (*storageV1.StorageClass, error) {
	return cache.clients.StorageClassInformer.Lister().Get(className)
}

// Implement scheduler/algorithm/predicates/predicates.go#PersistentVolumeClaimInfo interface
func (cache *SchedulerCache) GetPersistentVolumeClaimInfo(nameSpace, name string) (*v1.PersistentVolumeClaim, error) {
	return cache.clients.PVCInformer.Lister().PersistentVolumeClaims(nameSpace).Get(name)
}

// Implement scheduler/algorithm/predicates/predicates.go#PersistentVolumeClaimInfo interface
func (cache *SchedulerCache) GetPersistentVolumeInfo(name string) (*v1.PersistentVolume, error) {
	return cache.clients.PVInformer.Lister().Get(name)
}

// dumpState dumps summary statistics for the cache. Must be called with lock already acquired
func (cache *SchedulerCache) dumpState(context string) {
	if log.Log(log.ShimCacheExternal).Core().Enabled(zapcore.DebugLevel) {
		log.Log(log.ShimCacheExternal).Debug("Scheduler cache state ("+context+")",
			zap.Int("nodes", len(cache.nodesMap)),
			zap.Int("pods", len(cache.podsMap)),
			zap.Int("assumed", len(cache.assumedPods)),
			zap.Int("podsAssigned", cache.nodePodCount()),
			zap.Any("phases", cache.podPhases()))
	}
}

func (cache *SchedulerCache) podPhases() map[string]int {
	result := make(map[string]int)

	for _, pod := range cache.podsMap {
		key := string(pod.Status.Phase)
		count, ok := result[key]
		if !ok {
			count = 0
		}
		count++
		result[key] = count
	}
	return result
}

func (cache *SchedulerCache) nodePodCount() int {
	result := 0
	for _, node := range cache.nodesMap {
		result += len(node.Pods)
	}
	return result
}

// IsPVCUsedByPods determines if a given volume claim is in use by any current pods. This is explicitly for the use
// of the predicate shared lister and requires that the scheduler cache lock be held while accessing.
func (cache *SchedulerCache) IsPVCUsedByPods(key string) bool {
	_, ok := cache.pvcRefCounts[key]
	return ok
}

func (cache *SchedulerCache) updatePVCRefCounts(node *framework.NodeInfo, removeNode bool) {
	nodeName := node.Node().Name
	for k, v := range cache.pvcRefCounts {
		delete(v, nodeName)
		if len(v) == 0 {
			delete(cache.pvcRefCounts, k)
		}
	}

	if !removeNode {
		for k, count := range node.PVCRefCounts {
			entry, ok := cache.pvcRefCounts[k]
			if !ok {
				entry = make(map[string]int)
				cache.pvcRefCounts[k] = entry
			}
			entry[nodeName] = count
		}
	}
}

func (cache *SchedulerCache) GetCycleState(pod *v1.Pod) *framework.CycleState {
	if pod == nil {
		return nil
	}
	cache.lock.RLock()
	defer cache.lock.RUnlock()
	return cache.podsCycleState[string(pod.UID)]
}

func (cache *SchedulerCache) StoreCycleState(pod *v1.Pod, cycleState *framework.CycleState) {
	if pod == nil {
		return
	}
	cache.lock.Lock()
	defer cache.lock.Unlock()
	cache.podsCycleState[string(pod.UID)] = cycleState
}

func (cache *SchedulerCache) DeleteCycleState(pod *v1.Pod) {
	if pod == nil {
		return
	}
	cache.lock.Lock()
	defer cache.lock.Unlock()
	delete(cache.podsCycleState, string(pod.UID))
}

// StorePodVolumes stores the volumes assumed for the pod.
func (cache *SchedulerCache) StorePodVolumes(podKey string, podVolumes *volumebinding.PodVolumes) {
	cache.lock.Lock()
	defer cache.lock.Unlock()
	cache.podVolumes[podKey] = podVolumes
}

// DeletePodVolumes removes the volumes stored for the pod and returns them, or nil if there are none.
func (cache *SchedulerCache) DeletePodVolumes(podKey string) *volumebinding.PodVolumes {
	cache.lock.Lock()
	defer cache.lock.Unlock()
	podVolumes := cache.podVolumes[podKey]
	delete(cache.podVolumes, podKey)
	return podVolumes
}

func (cache *SchedulerCache) GetSchedulerCacheDao() SchedulerCacheDao {
	cache.lock.RLock()
	defer cache.lock.RUnlock()

	nodes := make(map[string]NodeDao)
	pods := make(map[string]PodDao)
	priorityClasses := make(map[string]PriorityClassDao)
	podSchedulingInfoByUID := make(map[string]*PodSchedulingInfoDao)

	for nodeName, nodeInfo := range cache.nodesMap {
		node := nodeInfo.Node().DeepCopy()
		nodes[nodeName] = NodeDao{
			Name:              node.Name,
			UID:               node.UID,
			NodeInfo:          node.Status.NodeInfo,
			CreationTimestamp: node.CreationTimestamp.Time,
			Annotations:       node.Annotations,
			Labels:            node.Labels,
			PodCIDRs:          node.Spec.PodCIDRs,
			Taints:            node.Spec.Taints,
			Addresses:         node.Status.Addresses,
			Allocatable:       node.Status.Allocatable,
			Capacity:          node.Status.Capacity,
			Conditions:        node.Status.Conditions,
		}
	}

	for podUID, pod := range cache.podsMap {
		podCopy := pod.DeepCopy()
		podSchedulingInfoByUID[podUID] = &PodSchedulingInfoDao{
			Namespace: podCopy.Namespace,
			Name:      podCopy.Name,
			UID:       podCopy.UID,
		}
		containers := make([]ContainerDao, 0, len(podCopy.Spec.Containers))
		for _, container := range podCopy.Spec.Containers {
			containers = append(containers, ContainerDao{
				Name:      container.Name,
				Resources: container.Resources,
			})
		}
		pods[fmt.Sprintf("%s/%s", podCopy.Namespace, podCopy.Name)] = PodDao{
			Namespace:         podCopy.Namespace,
			Name:              podCopy.Name,
			GenerateName:      podCopy.GenerateName,
			UID:               podCopy.UID,
			CreationTimestamp: podCopy.CreationTimestamp.Time,
			Annotations:       podCopy.Annotations,
			Labels:            podCopy.Labels,
			Affinity:          podCopy.Spec.Affinity,
			NodeName:          podCopy.Spec.NodeName,
			NodeSelector:      podCopy.Spec.NodeSelector,
			PriorityClassName: podCopy.Spec.PriorityClassName,
			Priority:          podCopy.Spec.Priority,
			PreemptionPolicy:  podCopy.Spec.PreemptionPolicy,
			SchedulerName:     podCopy.Spec.SchedulerName,
			Containers:        containers,
			Status:            podCopy.Status,
		}
	}

	for pcName, pc := range cache.pcMap {
		priorityClasses[pcName] = PriorityClassDao{
			Name:             pc.Name,
			Annotations:      pc.Annotations,
			Labels:           pc.Labels,
			Value:            pc.Value,
			GlobalDefault:    pc.GlobalDefault,
			PreemptionPolicy: pc.PreemptionPolicy,
		}
	}

	for podUID, nodeName := range cache.assignedPods {
		if info, ok := podSchedulingInfoByUID[podUID]; ok {
			info.AssignedNode = nodeName
		}
	}
	for podUID, allBound := range cache.assumedPods {
		if info, ok := podSchedulingInfoByUID[podUID]; ok {
			info.Assumed = true
			info.AllVolumesBound = allBound
		}
	}

	podSchedulingInfoByName := make(map[string]PodSchedulingInfoDao)
	for _, info := range podSchedulingInfoByUID {
		podSchedulingInfoByName[fmt.Sprintf("%s/%s", info.Namespace, info.Name)] = *info
	}

	return SchedulerCacheDao{
		Statistics: SchedulerCacheStatisticsDao{
			Nodes:           len(cache.nodesMap),
			Pods:            len(cache.podsMap),
			PriorityClasses: len(cache.pcMap),
			Assumed:         len(cache.assumedPods),
			PodsAssigned:    cache.nodePodCount(),
			Phases:          cache.podPhases(),
		},
		Nodes:           nodes,
		Pods:            pods,
		PriorityClasses: priorityClasses,
		SchedulingPods:  podSchedulingInfoByName,
	}
}
