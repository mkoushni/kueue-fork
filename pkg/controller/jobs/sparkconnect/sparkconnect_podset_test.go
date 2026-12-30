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
	"testing"

	spark "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/kueue/pkg/resources"
)

func TestSparkConnectDemand(t *testing.T) {
	cases := map[string]struct {
		change                       func(*spark.SparkConnect)
		count                        int32
		serverMemory, executorMemory string
	}{
		"fixed instances": {count: 2, serverMemory: "1408Mi", executorMemory: "1408Mi"},
		"fixed zero":      {change: func(c *spark.SparkConnect) { c.Spec.Executor.Instances = ptr.To[int32](0) }, count: 0, serverMemory: "1408Mi", executorMemory: "1408Mi"},
		"enabled API bound takes precedence": {
			change: func(c *spark.SparkConnect) {
				c.Spec.DynamicAllocation = &spark.DynamicAllocation{Enabled: true, MaxExecutors: ptr.To[int32](5)}
				c.Spec.SparkConf = map[string]string{"spark.dynamicAllocation.maxExecutors": "3"}
			}, count: 5, serverMemory: "1408Mi", executorMemory: "1408Mi",
		},
		"sparkConf bound is used when API allocation is disabled": {
			change: func(c *spark.SparkConnect) {
				c.Spec.DynamicAllocation = &spark.DynamicAllocation{Enabled: false, MaxExecutors: ptr.To[int32](5)}
				c.Spec.SparkConf = map[string]string{"spark.dynamicAllocation.enabled": "TRUE", "spark.dynamicAllocation.maxExecutors": "3"}
			}, count: 3, serverMemory: "1408Mi", executorMemory: "1408Mi",
		},
		"explicit overhead takes precedence and includes off heap and PySpark memory": {
			change: func(c *spark.SparkConnect) {
				c.Spec.SparkConf = map[string]string{"spark.executor.memoryOverhead": "512m", "spark.executor.memoryOverheadFactor": "0.75", "spark.kubernetes.memoryOverheadFactor": "0.5",
					"spark.memory.offHeap.enabled": "TRUE", "spark.memory.offHeap.size": "128m", "spark.executor.pyspark.memory": "256m"}
			}, count: 2, serverMemory: "1536Mi", executorMemory: "1920Mi",
		},
		"executor factor takes precedence over global factor": {
			change: func(c *spark.SparkConnect) {
				c.Spec.SparkConf = map[string]string{"spark.executor.memoryOverheadFactor": "0.75", "spark.kubernetes.memoryOverheadFactor": "0.5"}
			},
			count: 2, serverMemory: "1536Mi", executorMemory: "1792Mi",
		},
		"executor sparkConf memory fallback": {
			change: func(c *spark.SparkConnect) {
				c.Spec.Executor.Memory = nil
				c.Spec.SparkConf = map[string]string{"spark.executor.memory": "2g"}
			},
			count: 2, serverMemory: "1408Mi", executorMemory: "2432Mi",
		},
		"server template memory fallback": {
			change: func(c *spark.SparkConnect) {
				c.Spec.Server.Memory = nil
				c.Spec.Server.Template = &corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{
					{Name: sparkDriverContainerName, Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")}}},
				}}}
			}, count: 2, serverMemory: "2Gi", executorMemory: "1408Mi",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			conn := testConnect()
			if tc.change != nil {
				tc.change(conn)
			}
			sets, err := buildPodSets(conn)
			if err != nil {
				t.Fatal(err)
			}
			if len(sets) != 2 || sets[0].Name != serverPodSetName || sets[0].Count != 1 ||
				sets[1].Name != executorPodSetName || sets[1].Count != tc.count {
				t.Fatalf("unexpected PodSets: %+v", sets)
			}
			for i, mem := range []string{tc.serverMemory, tc.executorMemory} {
				req := resources.PodRequests(&sets[i].Template.Spec)
				if !req.Cpu().Equal(resource.MustParse("500m")) || !req.Memory().Equal(resource.MustParse(mem)) {
					t.Errorf("%s requests = %v, want CPU 500m and memory %s", sets[i].Name, req, mem)
				}
			}
			server := resources.PodRequests(&sets[0].Template.Spec)
			executor := resources.PodRequests(&sets[1].Template.Spec)
			totalCPU := server.Cpu().MilliValue() + int64(sets[1].Count)*executor.Cpu().MilliValue()
			if want := int64(500) * (1 + int64(tc.count)); totalCPU != want {
				t.Errorf("total CPU=%dm, want %dm", totalCPU, want)
			}
		})
	}
}
