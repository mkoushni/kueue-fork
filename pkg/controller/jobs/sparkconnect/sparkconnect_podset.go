/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package sparkconnect

import (
	"fmt"
	"strconv"

	sparkv1alpha1 "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	sparkcommon "github.com/kubeflow/spark-operator/v2/pkg/common"
	sparkutil "github.com/kubeflow/spark-operator/v2/pkg/util"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/jobs/pod/constants"
	"sigs.k8s.io/kueue/pkg/podset"
)

const (
	sparkDriverContainerName   = "spark-kubernetes-driver"
	sparkExecutorContainerName = "spark-kubernetes-executor"
	minimumMemoryOverheadBytes = int64(384 << 20)
)

func buildPodSets(conn *sparkv1alpha1.SparkConnect) ([]kueue.PodSet, error) {
	server, err := rolePodTemplate(conn, conn.Spec.Server.SparkPodSpec, sparkDriverContainerName, "server")
	if err != nil {
		return nil, fmt.Errorf("build server PodSet: %w", err)
	}
	executor, err := rolePodTemplate(conn, conn.Spec.Executor.SparkPodSpec, sparkExecutorContainerName, "executor")
	if err != nil {
		return nil, fmt.Errorf("build executor PodSet: %w", err)
	}
	count, err := executorCount(conn)
	if err != nil {
		return nil, err
	}
	return []kueue.PodSet{
		{Name: serverPodSetName, Template: server, Count: 1},
		{Name: executorPodSetName, Template: executor, Count: count},
	}, nil
}

func rolePodTemplate(conn *sparkv1alpha1.SparkConnect, spec sparkv1alpha1.SparkPodSpec, containerName, role string) (corev1.PodTemplateSpec, error) {
	var template corev1.PodTemplateSpec
	if spec.Template != nil {
		template = *spec.Template.DeepCopy()
	}
	container := -1
	for i := range template.Spec.Containers {
		if template.Spec.Containers[i].Name == containerName {
			container = i
			break
		}
	}
	if container < 0 {
		if len(template.Spec.Containers) == 0 {
			template.Spec.Containers = []corev1.Container{{Name: containerName}}
			container = 0
		} else {
			container = 0
		}
	}
	if spec.CoreRequest == nil || spec.CoreRequest.Sign() <= 0 {
		return corev1.PodTemplateSpec{}, fmt.Errorf("spec.%s.coreRequest must be a positive quantity", role)
	}
	memory, err := memoryRequest(conn, spec, role, template.Spec.Containers[container])
	if err != nil {
		return corev1.PodTemplateSpec{}, err
	}
	main := &template.Spec.Containers[container]
	if main.Resources.Requests == nil {
		main.Resources.Requests = corev1.ResourceList{}
	}
	main.Resources.Requests[corev1.ResourceCPU] = spec.CoreRequest.DeepCopy()
	main.Resources.Requests[corev1.ResourceMemory] = memory
	if template.Annotations == nil {
		template.Annotations = map[string]string{}
	}
	template.Annotations[constants.SuspendedByParentAnnotation] = FrameworkName
	return template, nil
}

func memoryRequest(conn *sparkv1alpha1.SparkConnect, spec sparkv1alpha1.SparkPodSpec, role string, main corev1.Container) (resource.Quantity, error) {
	confRole := "executor"
	if role == "server" {
		confRole = "driver"
	}
	memoryValue := spec.Memory
	if memoryValue == nil || *memoryValue == "" {
		if role == "executor" {
			if configured, ok := conn.Spec.SparkConf["spark.executor.memory"]; ok && configured != "" {
				memoryValue = &configured
			}
		}
		if memoryValue == nil {
			if request, ok := main.Resources.Requests[corev1.ResourceMemory]; ok && request.Sign() > 0 {
				return request.DeepCopy(), nil
			}
			return resource.Quantity{}, fmt.Errorf("spec.%s.memory or a positive template memory request is required", role)
		}
	}
	memory, err := sparkutil.ParseSparkMemoryString(*memoryValue)
	if err != nil {
		return resource.Quantity{}, fmt.Errorf("invalid spec.%s.memory: %w", role, err)
	}
	if overhead, ok := conn.Spec.SparkConf["spark."+confRole+".memoryOverhead"]; ok && overhead != "" {
		quantity, err := sparkutil.ParseSparkMemoryString(overhead)
		if err != nil {
			return resource.Quantity{}, fmt.Errorf("invalid spark.%s.memoryOverhead: %w", confRole, err)
		}
		memory.Add(quantity)
	} else {
		factor := 0.1
		if role == "executor" {
			if configured, ok := conn.Spec.SparkConf["spark.executor.memoryOverheadFactor"]; ok {
				factor, err = strconv.ParseFloat(configured, 64)
				if err != nil || factor < 0 {
					return resource.Quantity{}, fmt.Errorf("invalid spark.executor.memoryOverheadFactor %q", configured)
				}
			} else if configured, ok := conn.Spec.SparkConf["spark.kubernetes.memoryOverheadFactor"]; ok {
				factor, err = strconv.ParseFloat(configured, 64)
				if err != nil || factor < 0 {
					return resource.Quantity{}, fmt.Errorf("invalid spark.kubernetes.memoryOverheadFactor %q", configured)
				}
			}
		} else if configured, ok := conn.Spec.SparkConf["spark.kubernetes.memoryOverheadFactor"]; ok {
			factor, err = strconv.ParseFloat(configured, 64)
			if err != nil || factor < 0 {
				return resource.Quantity{}, fmt.Errorf("invalid spark.kubernetes.memoryOverheadFactor %q", configured)
			}
		}
		overhead := int64(float64(memory.Value()) * factor)
		if overhead < minimumMemoryOverheadBytes {
			overhead = minimumMemoryOverheadBytes
		}
		memory.Add(*resource.NewQuantity(overhead, resource.BinarySI))
	}
	if role == "executor" {
		if pysparkMemory := conn.Spec.SparkConf["spark.executor.pyspark.memory"]; pysparkMemory != "" {
			quantity, err := sparkutil.ParseSparkMemoryString(pysparkMemory)
			if err != nil {
				return resource.Quantity{}, fmt.Errorf("invalid spark.executor.pyspark.memory: %w", err)
			}
			memory.Add(quantity)
		}
	}
	if role == "executor" {
		offHeapEnabled := false
		if configured, ok := conn.Spec.SparkConf["spark.memory.offHeap.enabled"]; ok {
			offHeapEnabled, err = strconv.ParseBool(configured)
			if err != nil {
				return resource.Quantity{}, fmt.Errorf("invalid spark.memory.offHeap.enabled %q: must be a boolean", configured)
			}
		}
		if !offHeapEnabled {
			return memory, nil
		}
		size := conn.Spec.SparkConf["spark.memory.offHeap.size"]
		if size == "" {
			return resource.Quantity{}, fmt.Errorf("spark.memory.offHeap.size is required when off-heap memory is enabled")
		}
		offHeap, err := sparkutil.ParseSparkMemoryString(size)
		if err != nil {
			return resource.Quantity{}, fmt.Errorf("invalid spark.memory.offHeap.size: %w", err)
		}
		memory.Add(offHeap)
	}
	return memory, nil
}

func dynamicAllocationEnabled(conn *sparkv1alpha1.SparkConnect) bool {
	if conn.Spec.DynamicAllocation != nil && conn.Spec.DynamicAllocation.Enabled {
		return true
	}
	if value, ok := conn.Spec.SparkConf[sparkcommon.SparkDynamicAllocationEnabled]; ok {
		enabled, _ := strconv.ParseBool(value)
		return enabled
	}
	return false
}

func executorCount(conn *sparkv1alpha1.SparkConnect) (int32, error) {
	if dynamicAllocationEnabled(conn) {
		var count int32
		if conn.Spec.DynamicAllocation != nil && conn.Spec.DynamicAllocation.Enabled && conn.Spec.DynamicAllocation.MaxExecutors != nil {
			count = *conn.Spec.DynamicAllocation.MaxExecutors
		} else {
			value, ok := conn.Spec.SparkConf[sparkcommon.SparkDynamicAllocationMaxExecutors]
			if !ok || value == "" {
				return 0, fmt.Errorf("dynamic allocation requires maxExecutors in spec.dynamicAllocation.maxExecutors or sparkConf[%q]", sparkcommon.SparkDynamicAllocationMaxExecutors)
			}
			parsed, err := strconv.ParseInt(value, 10, 32)
			if err != nil {
				return 0, fmt.Errorf("sparkConf[%q] must be an integer: %w", sparkcommon.SparkDynamicAllocationMaxExecutors, err)
			}
			count = int32(parsed)
		}
		if count <= 0 {
			return 0, fmt.Errorf("dynamic allocation maxExecutors must be positive")
		}
		return count, nil
	}
	if conn.Spec.Executor.Instances == nil {
		return 0, fmt.Errorf("fixed allocation requires spec.executor.instances")
	}
	if *conn.Spec.Executor.Instances < 0 {
		return 0, fmt.Errorf("spec.executor.instances cannot be negative")
	}
	return *conn.Spec.Executor.Instances, nil
}

func applyPodSetInfo(template *corev1.PodTemplateSpec, info podset.PodSetInfo) error {
	if template.Annotations == nil {
		template.Annotations = map[string]string{}
	}
	template.Annotations[constants.SuspendedByParentAnnotation] = FrameworkName
	current := podset.PodSetInfo{
		Annotations:     template.Annotations,
		Labels:          template.Labels,
		NodeSelector:    template.Spec.NodeSelector,
		Tolerations:     template.Spec.Tolerations,
		SchedulingGates: template.Spec.SchedulingGates,
	}
	if err := current.Merge(info); err != nil {
		return err
	}
	template.Annotations = current.Annotations
	template.Labels = current.Labels
	template.Spec.NodeSelector = current.NodeSelector
	template.Spec.Tolerations = current.Tolerations
	template.Spec.SchedulingGates = current.SchedulingGates
	template.Annotations[constants.SuspendedByParentAnnotation] = FrameworkName
	return nil
}

func restorePodSetInfo(template *corev1.PodTemplateSpec, info podset.PodSetInfo) bool {
	before := template.DeepCopy()
	template.Annotations = mapsClone(info.Annotations)
	template.Labels = mapsClone(info.Labels)
	template.Spec.NodeSelector = mapsClone(info.NodeSelector)
	template.Spec.Tolerations = append([]corev1.Toleration(nil), info.Tolerations...)
	template.Spec.SchedulingGates = append([]corev1.PodSchedulingGate(nil), info.SchedulingGates...)
	if template.Annotations == nil {
		template.Annotations = map[string]string{}
	}
	template.Annotations[constants.SuspendedByParentAnnotation] = FrameworkName
	return !equality.Semantic.DeepEqual(before, template)
}

func mapsClone[K comparable, V any](in map[K]V) map[K]V {
	if in == nil {
		return nil
	}
	out := make(map[K]V, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}
