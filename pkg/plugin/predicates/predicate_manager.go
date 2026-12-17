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

package predicates

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"time"

	"go.uber.org/zap"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apiserver/pkg/util/feature"
	"k8s.io/component-base/config/v1alpha1"
	"k8s.io/component-base/featuregate"
	"k8s.io/klog/v2"
	schedConfig "k8s.io/kube-scheduler/config/v1"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/features"
	apiConfig "k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/apis/config/scheme"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/names"
	fwruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	"k8s.io/kubernetes/pkg/scheduler/metrics"

	"github.com/apache/yunikorn-k8shim/pkg/log"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

type PredicateManager interface {
	PreFilter(pod *v1.Pod, allocate bool) (feasibleNodes map[string]*si.Empty, cycleState *framework.CycleState, error error)
	// Filter Predicates checks if a pod can fit on a node.
	// Returns the name of the predicate plugin that failed (may be empty) and any error encountered.
	Filter(pod *v1.Pod, node *framework.NodeInfo, cycleState *framework.CycleState, allocate bool) (error error)
	// PreemptionPredicates checks if a pod can be scheduled on the node by preempting victims.
	// Returns the victim index that allows the pod to fit, or -1 if none.
	PreemptionFilter(pod *v1.Pod, node *framework.NodeInfo, cycleState *framework.CycleState, victims []*v1.Pod, startIndex int) (index int, filterErrors map[string]int32)
	// PrepareReserve runs the PreFilter and Filter of the Reserve plugins for the node, and returns the cycle state for Reserve.
	PrepareReserve(pod *v1.Pod, node *framework.NodeInfo) (*framework.CycleState, error)
	// Reserve Binding cycle - Reserve the node
	Reserve(pod *v1.Pod, cycleState *framework.CycleState, nodeName string) error
	// PreBind Binding cycle - PreBind the node
	PreBind(pod *v1.Pod, cycleState *framework.CycleState, nodeName string) error
	// Unreserve Binding cycle - Unreserve the node, which may be gone from the cache
	Unreserve(pod *v1.Pod, cycleState *framework.CycleState, nodeName string)
}

var _ PredicateManager = &predicateManagerImpl{}

// PluginError is the error of a plugin. Plugin is empty if no single plugin failed.
type PluginError struct {
	Plugin  string
	Message string
}

func (e *PluginError) Error() string {
	return e.Message
}

// FailedPlugin returns the plugin that err comes from, or an empty string.
func FailedPlugin(err error) string {
	if pluginErr, ok := errors.AsType[*PluginError](err); ok {
		return pluginErr.Plugin
	}
	return ""
}

var configDecoder = scheme.Codecs.UniversalDecoder()

type predicateManagerImpl struct {
	reservationPreFilters *[]fwk.PreFilterPlugin
	allocationPreFilters  *[]fwk.PreFilterPlugin
	reservationFilters    *[]fwk.FilterPlugin
	allocationFilters     *[]fwk.FilterPlugin
	reservePlugins        *[]fwk.ReservePlugin
	reservePreFilters     *[]fwk.PreFilterPlugin // PreFilter of the Reserve plugins
	reserveFilters        *[]fwk.FilterPlugin    // Filter of the Reserve plugins
	preBindPlugins        *[]fwk.PreBindPlugin
	klogger               klog.Logger
	sharedLister          fwk.SharedLister
}

func (p *predicateManagerImpl) PreemptionFilter(pod *v1.Pod, node *framework.NodeInfo, cycleState *framework.CycleState, victims []*v1.Pod, startIndex int) (int, map[string]int32) {
	ctx := context.Background()

	// clone node so that we can modify it here for predicate checks
	preemptingNode := node.Snapshot()

	stateCopy := framework.NewCycleState()
	if cycleState != nil {
		if cs, ok := cycleState.Clone().(*framework.CycleState); ok {
			stateCopy = cs
		}
	}

	pluginErrors := make(map[string]int32)
	// remove pods up through startIndex -- all of these are required to be removed to satisfy resource constraints
	for i := 0; i < startIndex && i < len(victims); i++ {
		if err := p.removePod(ctx, preemptingNode, stateCopy, pod, victims[i]); err != nil {
			pluginErrors[err.Error()]++
			return -1, pluginErrors
		}
	}

	// loop through remaining pods
	for i := startIndex; i < len(victims); i++ {
		if err := p.removePod(ctx, preemptingNode, stateCopy, pod, victims[i]); err != nil {
			pluginErrors[err.Error()]++
			return -1, pluginErrors
		}
		status := p.runFilterPlugins(ctx, *p.allocationFilters, stateCopy, pod, preemptingNode)
		if status.IsSuccess() {
			return i, nil
		} else {
			pluginErrors[status.Message()]++
		}
	}

	// no fit, log and return
	log.Log(log.ShimPredicates).Debug("Filter checks failed during preemption check, no fit",
		zap.String("podUID", string(pod.UID)),
		zap.String("nodeID", node.Node().Name))
	return -1, pluginErrors
}

// PrepareReserve builds a new cycle state for every Reserve. The core allocates a pod on its required node, or on the
// node of a placeholder it replaces, without the allocation predicates, so the stored cycle state can miss the node.
func (p *predicateManagerImpl) PrepareReserve(pod *v1.Pod, node *framework.NodeInfo) (*framework.CycleState, error) {
	ctx := context.Background()
	cycleState := framework.NewCycleState()
	status, feasibleNodes := p.runPreFilterPlugins(ctx, cycleState, *p.reservePreFilters, pod)
	if !status.IsSuccess() {
		return nil, &PluginError{Plugin: status.Plugin(), Message: status.Message()}
	}
	if _, ok := feasibleNodes[node.Node().Name]; len(feasibleNodes) > 0 && !ok {
		return nil, fmt.Errorf("node %s is not feasible for the pod", node.Node().Name)
	}
	if status = p.runFilterPlugins(ctx, *p.reserveFilters, cycleState, pod, node); !status.IsSuccess() {
		return nil, &PluginError{Plugin: status.Plugin(), Message: status.Message()}
	}
	return cycleState, nil
}

func (p *predicateManagerImpl) Reserve(pod *v1.Pod, cycleState *framework.CycleState, nodeName string) error {
	reservePl := *p.reservePlugins
	for _, pl := range reservePl {
		plugin := pl.Name()
		status := pl.Reserve(context.Background(), cycleState, pod, nodeName)
		if !status.IsSuccess() {
			err := &PluginError{Plugin: plugin, Message: status.Message()}
			log.Log(log.ShimPredicates).Error("failed running reserve plugin",
				zap.String("pluginName", plugin),
				zap.String("pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)),
				zap.Error(err))
			return err
		}
	}
	return nil
}

func (p *predicateManagerImpl) PreBind(pod *v1.Pod, cycleState *framework.CycleState, nodeName string) error {
	preBindPl := *p.preBindPlugins
	for _, pl := range preBindPl {
		plugin := pl.Name()
		status := pl.PreBind(context.Background(), cycleState, pod, nodeName)
		if !status.IsSuccess() {
			err := &PluginError{Plugin: plugin, Message: status.Message()}
			log.Log(log.ShimPredicates).Error("failed running preBind plugin",
				zap.String("pluginName", plugin),
				zap.String("pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)),
				zap.Error(err))
			return err
		}
	}
	return nil
}

func (p *predicateManagerImpl) Unreserve(pod *v1.Pod, cycleState *framework.CycleState, nodeName string) {
	// reverse order of Reserve, as in the scheduler framework
	for _, pl := range slices.Backward(*p.reservePlugins) {
		pl.Unreserve(context.Background(), cycleState, pod, nodeName)
	}
}

func (p *predicateManagerImpl) removePod(ctx context.Context, node fwk.NodeInfo, state *framework.CycleState, podToSchedule *v1.Pod, victim *v1.Pod) error {
	if victim == nil {
		return nil
	}
	if err := node.RemovePod(p.klogger, victim); err != nil {
		log.Log(log.ShimPredicates).Debug("Failed to remove pod from nodeInfo during preemption check",
			zap.String("podUID", string(victim.UID)),
			zap.Error(err))
		return nil
	}
	podInfo, err := framework.NewPodInfo(victim)
	if err != nil {
		return err
	}
	var skipPlugins sets.Set[string]
	if state != nil {
		skipPlugins = state.GetSkipFilterPlugins()
	}
	for _, pl := range *p.allocationPreFilters {
		if skipPlugins.Has(pl.Name()) {
			continue
		}
		if ext := pl.PreFilterExtensions(); ext != nil {
			if status := ext.RemovePod(ctx, state, podToSchedule, podInfo, node); !status.IsSuccess() {
				log.Log(log.ShimPredicates).Debug("Failed to remove pod in prefilter extension",
					zap.String("plugin", pl.Name()),
					zap.String("podUID", string(victim.UID)),
					zap.String("status", status.Message()))
				return status.AsError()
			}
		}
	}
	return nil
}

func (p *predicateManagerImpl) PreFilter(pod *v1.Pod, allocate bool) (map[string]*si.Empty, *framework.CycleState, error) {
	ctx := context.Background()
	cycleState := framework.NewCycleState()

	var status *fwk.Status
	var feasibleNodes map[string]*si.Empty
	if allocate {
		status, feasibleNodes = p.runPreFilterPlugins(ctx, cycleState, *p.allocationPreFilters, pod)
	} else {
		status, feasibleNodes = p.runPreFilterPlugins(ctx, cycleState, *p.reservationPreFilters, pod)
	}
	if !status.IsSuccess() && !status.IsSkip() {
		return map[string]*si.Empty{}, nil, errors.New(status.Message())
	}
	return feasibleNodes, cycleState, nil
}

func (p *predicateManagerImpl) runPreFilterPlugins(ctx context.Context, cycleState *framework.CycleState, plugins []fwk.PreFilterPlugin, pod *v1.Pod) (*fwk.Status, map[string]*si.Empty) {
	skipPlugins := sets.New[string]()
	feasibleNodes := make(map[string]*si.Empty)
	allNodes, err := p.sharedLister.NodeInfos().List()
	if err != nil {
		log.Log(log.ShimPredicates).Error("failed to list nodes",
			zap.Error(err))
		return fwk.AsStatus(err), feasibleNodes
	}
	mergedPreFilterResults := &fwk.PreFilterResult{}
	for _, pl := range plugins {
		plugin := pl.Name()
		nodes, status := pl.PreFilter(ctx, cycleState, pod, allNodes)
		if status.IsSkip() {
			skipPlugins.Insert(plugin)
			continue
		}
		if status.IsRejected() {
			return status.WithPlugin(plugin), map[string]*si.Empty{}
		}
		if !status.IsSuccess() {
			err := errors.New(status.Message())
			log.Log(log.ShimPredicates).Error("failed running PreFilter plugin",
				zap.String("pluginName", plugin),
				zap.String("pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)),
				zap.Error(err))
			return fwk.AsStatus(fmt.Errorf("PreFilter plugin %q failed", plugin)).WithPlugin(plugin), map[string]*si.Empty{}
		}
		mergedPreFilterResults = mergedPreFilterResults.Merge(nodes)
	}
	if mergedPreFilterResults != nil {
		for n := range mergedPreFilterResults.NodeNames {
			feasibleNodes[n] = &si.Empty{}
		}
	}
	if skipPlugins.Len() > 0 {
		cycleState.SetSkipFilterPlugins(skipPlugins)
	}
	return nil, feasibleNodes
}

func (p *predicateManagerImpl) Filter(pod *v1.Pod, node *framework.NodeInfo, cycleState *framework.CycleState, allocate bool) error {
	ctx := context.Background()

	var status *fwk.Status
	if allocate {
		status = p.runFilterPlugins(ctx, *p.allocationFilters, cycleState, pod, node)
	} else {
		status = p.runFilterPlugins(ctx, *p.reservationFilters, cycleState, pod, node)
	}
	if !status.IsSuccess() {
		return errors.New(status.Message())
	}
	return nil
}

func (p *predicateManagerImpl) runFilterPlugins(ctx context.Context, plugins []fwk.FilterPlugin, cycleState *framework.CycleState, pod *v1.Pod, nodeInfo fwk.NodeInfo) *fwk.Status {
	skipPlugins := cycleState.GetSkipFilterPlugins()
	for _, pl := range plugins {
		plugin := pl.Name()

		// skip plugin if prefilter returned skip
		if skipPlugins.Has(plugin) {
			continue
		}
		status := pl.Filter(ctx, cycleState, pod, nodeInfo)
		if !status.IsSuccess() {
			if !status.IsRejected() {
				// Filter plugins are not supposed to return any status other than
				// Success or Unschedulable.
				log.Log(log.ShimPredicates).Error("failed running Filter plugin",
					zap.String("pluginName", plugin),
					zap.String("pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)),
					zap.String("message", status.Message()))
				return fwk.NewStatus(fwk.Error, fmt.Sprintf("Filter plugin %q failed", plugin)).WithPlugin(plugin)
			}
			return status.WithPlugin(plugin)
		}
	}
	return fwk.NewStatus(fwk.Success)
}

// EnableOptionalKubernetesFeatureGates turns on the optional Kubernetes features that YuniKorn supports.
// Call it before any Kubernetes code is initialized, and in tests that need these features.
func EnableOptionalKubernetesFeatureGates() {
	on := []featuregate.Feature{
		features.PodLevelResources,
		features.InPlacePodVerticalScaling,
		// the scheduler cache reads PodsWithRequiredNonHostScopedAntiAffinity, which NodeInfo fills only with this gate on
		features.InterPodAffinityHostnameFastPath,
	}
	for _, name := range on {
		log.Log(log.ShimPredicates).Debug("Enabling feature gate", zap.String("feature", string(name)))
		if err := SetFeatureGate(feature.DefaultMutableFeatureGate, name, true); err != nil {
			log.Log(log.ShimPredicates).Fatal("Unable to set feature gate", zap.String("feature", string(name)), zap.Error(err))
		}
	}
}

// SetFeatureGate turns a feature on or off by overriding its default, and leaves a feature locked to that value alone,
// as OverrideDefault refuses every locked feature. SetFromMap is not used: it keeps a refused value, and later calls fail on it.
func SetFeatureGate(gate featuregate.MutableFeatureGate, name featuregate.Feature, enabled bool) error {
	if spec, ok := gate.GetAll()[name]; ok && spec.LockToDefault && spec.Default == enabled {
		return nil
	}
	return gate.OverrideDefault(name, enabled)
}

// DisableUnsupportedDRAFeatures turns off the DRA features that the server or the shim does not support.
func DisableUnsupportedDRAFeatures(gate featuregate.MutableFeatureGate, serverExtendedResource bool) {
	// PreBind would call EventRecorder, which the framework handle does not support
	off := []featuregate.Feature{features.DRADeviceBindingConditions}
	if !serverExtendedResource {
		off = append(off, features.DRAExtendedResource)
	}
	for _, name := range off {
		if err := SetFeatureGate(gate, name, false); err != nil {
			log.Log(log.ShimPredicates).Warn("unable to turn off the feature", zap.String("feature", string(name)), zap.Error(err))
		}
	}
}

func NewPredicateManager(handle fwk.Handle, registry fwruntime.Registry, config *apiConfig.KubeSchedulerConfiguration) PredicateManager {
	// run only the simpler PreFilter plugins during reservation phase
	reservationPreFilters := map[string]bool{
		names.NodeAffinity:      true,
		names.NodePorts:         true,
		names.PodTopologySpread: true,
		names.InterPodAffinity:  true,
		// NodeResourcesFit : skip because during reservation, node resources are not enough
		// NodeVolumeLimits
		// VolumeRestrictions
		// VolumeBinding
		// VolumeZone
	}
	// run only the simpler Filter plugins during reservation phase
	reservationFilters := map[string]bool{
		names.NodeUnschedulable: true,
		names.NodeName:          true,
		names.TaintToleration:   true,
		names.NodeAffinity:      true,
		names.NodePorts:         true,
		names.PodTopologySpread: true,
		names.InterPodAffinity:  true,
		// NodeResourcesFit : skip because during reservation, node resources are not enough
		// VolumeRestrictions
		// NodeVolumeLimits
		// VolumeBinding
		// VolumeZone
	}

	var allocationFilters map[string]bool
	var allocationPreFilters map[string]bool
	// Reserve, PreBind and Unreserve are called lock free: these plugins must not read the cache there
	rp := map[string]bool{
		names.VolumeBinding: true,
	}
	s := reflect.ValueOf(handle.SharedDRAManager())
	if s.Kind() == reflect.Pointer {
		if !s.IsNil() {
			allocationPreFilters = map[string]bool{
				"*": true,
			}
			allocationFilters = allocationPreFilters
			rp[names.DynamicResources] = true
		} else {
			// Exclude DRA Plugin alone
			allocationPreFilters = map[string]bool{
				names.DeferredPodScheduling: true,
				names.InterPodAffinity:      true,
				names.NodeAffinity:          true,
				names.NodeDeclaredFeatures:  true,
				names.NodeName:              true,
				names.NodePorts:             true,
				names.NodeResourcesFit:      true,
				names.NodeUnschedulable:     true,
				names.NodeVolumeLimits:      true,
				names.PodTopologySpread:     true,
				names.TaintToleration:       true,
				names.VolumeBinding:         true,
				names.VolumeRestrictions:    true,
				names.VolumeZone:            true,
			}
			allocationFilters = allocationPreFilters
		}
	}
	return newPredicateManagerInternal(handle, registry, config, reservationPreFilters, allocationPreFilters, reservationFilters, allocationFilters, rp, rp)
}

func newPredicateManagerInternal(
	handle fwk.Handle,
	registry fwruntime.Registry,
	config *apiConfig.KubeSchedulerConfiguration,
	reservationPreFilters map[string]bool,
	allocationPreFilters map[string]bool,
	reservationFilters map[string]bool,
	allocationFilters map[string]bool,
	reservePluginsMap map[string]bool,
	preBindPluginsMap map[string]bool) *predicateManagerImpl {
	// ensure K8s scheduler metrics have been initialized in YK standalone mode to avoid SIGSEGV
	if metrics.Goroutines == nil {
		metrics.InitMetrics()
	}
	profile := config.Profiles[0] // first profile is default
	registeredPlugins := profile.Plugins
	createdPlugins := make([]fwk.Plugin, 0)

	// As of SchedulerConfiguration v1, all plugins implement MultiPoint, therefore we need to instantiate each one and
	// check to see what interfaces it implements dynamically
	createPlugins(handle, registry, &registeredPlugins.MultiPoint, profile.PluginConfig, &createdPlugins)

	resPre := make([]fwk.Plugin, 0)
	allocPre := make([]fwk.Plugin, 0)
	resFilt := make([]fwk.Plugin, 0)
	allocFilt := make([]fwk.Plugin, 0)

	reserve := make([]fwk.Plugin, 0)
	reservePre := make([]fwk.Plugin, 0)
	reserveFilt := make([]fwk.Plugin, 0)
	preBind := make([]fwk.Plugin, 0)

	addPlugins("PreFilter", createdPlugins, &resPre, reservationPreFilters)
	addPlugins("PreFilter", createdPlugins, &allocPre, allocationPreFilters)
	addPlugins("Filter", createdPlugins, &resFilt, reservationFilters)
	addPlugins("Filter", createdPlugins, &allocFilt, allocationFilters)
	addPlugins("Reserve", createdPlugins, &reserve, reservePluginsMap)
	addPlugins("PreFilter", createdPlugins, &reservePre, reservePluginsMap)
	addPlugins("Filter", createdPlugins, &reserveFilt, reservePluginsMap)
	addPlugins("PreBind", createdPlugins, &preBind, preBindPluginsMap)

	pm := &predicateManagerImpl{
		reservationPreFilters: preFilterPlugins(resPre),
		allocationPreFilters:  preFilterPlugins(allocPre),
		reservationFilters:    filterPlugins(resFilt),
		allocationFilters:     filterPlugins(allocFilt),
		reservePlugins:        reservePlugins(reserve),
		reservePreFilters:     preFilterPlugins(reservePre),
		reserveFilters:        filterPlugins(reserveFilt),
		preBindPlugins:        preBindPlugins(preBind),
		klogger:               klog.NewKlogr(),
		sharedLister:          handle.SnapshotSharedLister(),
	}

	return pm
}

func preFilterPlugins(plugins []fwk.Plugin) *[]fwk.PreFilterPlugin {
	result := make([]fwk.PreFilterPlugin, 0)
	for _, plugin := range plugins {
		prefilter, ok := plugin.(fwk.PreFilterPlugin)
		if ok {
			result = append(result, prefilter)
		}
	}
	return &result
}

func filterPlugins(plugins []fwk.Plugin) *[]fwk.FilterPlugin {
	result := make([]fwk.FilterPlugin, 0)
	for _, plugin := range plugins {
		filter, ok := plugin.(fwk.FilterPlugin)
		if ok {
			result = append(result, filter)
		}
	}
	return &result
}

func reservePlugins(plugins []fwk.Plugin) *[]fwk.ReservePlugin {
	result := make([]fwk.ReservePlugin, 0)
	for _, plugin := range plugins {
		reserve, ok := plugin.(fwk.ReservePlugin)
		if ok {
			result = append(result, reserve)
		}
	}
	return &result
}

func preBindPlugins(plugins []fwk.Plugin) *[]fwk.PreBindPlugin {
	result := make([]fwk.PreBindPlugin, 0)
	for _, plugin := range plugins {
		preBind, ok := plugin.(fwk.PreBindPlugin)
		if ok {
			result = append(result, preBind)
		}
	}
	return &result
}

func DefaultConfig() (*apiConfig.KubeSchedulerConfiguration, error) {
	versionedCfg := schedConfig.KubeSchedulerConfiguration{}
	versionedCfg.DebuggingConfiguration = *v1alpha1.NewRecommendedDebuggingConfiguration()

	scheme.Scheme.Default(&versionedCfg)
	cfg := apiConfig.KubeSchedulerConfiguration{}
	if err := scheme.Scheme.Convert(&versionedCfg, &cfg, nil); err != nil {
		return nil, err
	}

	// We don't set this field in pkg/scheduler/apis/config/{version}/conversion.go
	// because the field will be cleared later by API machinery during
	// conversion. See KubeSchedulerConfiguration internal type definition for
	// more details.
	cfg.APIVersion = schedConfig.SchemeGroupVersion.String()

	// Disable some plugins we don't want for YuniKorn
	removePlugin(&cfg, names.DefaultPreemption) // we do our own preemption algorithm
	removePlugin(&cfg, names.SchedulingGates)   // we want PreEnqueue, but not the default SchedulingGates behavior

	return &cfg, nil
}

// SetVolumeBindTimeout sets how long the VolumeBinding PreBind waits for the volumes, rounded up to a second.
// A negative timeout becomes zero, which the plugin accepts.
func SetVolumeBindTimeout(config *apiConfig.KubeSchedulerConfiguration, timeout time.Duration) {
	for _, profile := range config.Profiles {
		for _, pc := range profile.PluginConfig {
			if args, ok := pc.Args.(*apiConfig.VolumeBindingArgs); ok {
				args.BindTimeoutSeconds = max(0, int64(math.Ceil(timeout.Seconds())))
			}
		}
	}
}

func removePlugin(config *apiConfig.KubeSchedulerConfiguration, name string) {
	for _, profile := range config.Profiles {
		enabled := make([]apiConfig.Plugin, 0)

		for _, plugin := range profile.Plugins.MultiPoint.Enabled {
			if plugin.Name == name {
				profile.Plugins.MultiPoint.Disabled = append(profile.Plugins.MultiPoint.Disabled, plugin)
			} else {
				enabled = append(enabled, plugin)
			}
		}
		profile.Plugins.MultiPoint.Enabled = enabled
	}
}

func addPlugins(phase string, createdPlugins []fwk.Plugin, pluginList *[]fwk.Plugin, pluginFilter map[string]bool) {
	for _, plugin := range createdPlugins {
		name := plugin.Name()
		enabled, ok := pluginFilter[name]
		if !ok {
			enabled, ok = pluginFilter["*"] // check for wildcard
			if !ok {
				continue
			}
		}
		if enabled {
			log.Log(log.ShimPredicates).Debug("adding plugin", zap.String("phase", phase), zap.String("pluginName", name))
			*pluginList = append(*pluginList, plugin)
		}
	}
}

func createPlugins(handle fwk.Handle, registry fwruntime.Registry, plugins *apiConfig.PluginSet, profileConfig []apiConfig.PluginConfig, createdPlugins *[]fwk.Plugin) {
	pluginConfig := make(map[string]runtime.Object)
	for _, pc := range profileConfig {
		pluginConfig[pc.Name] = pc.Args
	}

	for _, p := range plugins.Enabled {
		cfg, err := getPluginArgsOrDefault(pluginConfig, p.Name)
		if err != nil {
			log.Log(log.ShimPredicates).Error("failed to create plugin config", zap.String("pluginName", p.Name), zap.Error(err))
			continue
		}
		log.Log(log.ShimPredicates).Debug("plugin config created", zap.String("pluginName", p.Name), zap.Any("cfg", cfg))

		factory := registry[p.Name]
		plugin, err := factory(context.Background(), cfg, handle)
		if err != nil {
			log.Log(log.ShimPredicates).Error("failed to create plugin", zap.String("pluginName", p.Name), zap.Error(err))
			continue
		}
		log.Log(log.ShimPredicates).Debug("plugin created", zap.String("pluginName", p.Name))
		*createdPlugins = append(*createdPlugins, plugin)
	}
}

// getPluginArgsOrDefault returns a configuration provided by the user or builds
// a default from the scheme. Returns `nil, nil` if the plugin does not have a
// defined arg types, such as in-tree plugins that don't require configuration
// or out-of-tree plugins.
func getPluginArgsOrDefault(pluginConfig map[string]runtime.Object, name string) (runtime.Object, error) {
	res, ok := pluginConfig[name]
	if ok {
		return res, nil
	}
	// Use defaults from latest config API version.
	gvk := schedConfig.SchemeGroupVersion.WithKind(name + "Args")
	obj, _, err := configDecoder.Decode(nil, &gvk, nil)
	if runtime.IsNotRegisteredError(err) {
		// This plugin doesn't require configuration.
		return nil, nil
	}
	return obj, err
}

func IsWildCard(event fwk.ClusterEvent) bool {
	return event.Resource == fwk.WildCard && event.ActionType == fwk.All
}
