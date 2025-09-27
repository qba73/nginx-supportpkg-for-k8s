/**

Copyright 2024 F5, Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

**/

package job

import (
	"os"
	"strings"

	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"time"

	"github.com/nginxinc/nginx-k8s-supportpkg/collector"
	data_collector "github.com/nginxinc/nginx-k8s-supportpkg/collector"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type Job struct {
	Name    string
	Timeout time.Duration
	Execute func(dc *collector.DataCollector, ctx context.Context, ch chan JobResult)
}

type JobResult struct {
	Files   map[string][]byte
	Error   error
	Skipped bool
}

func (j Job) Collect(dc *collector.DataCollector) (error, bool, []string) {
	ch := make(chan JobResult, 1)

	ctx, cancel := context.WithTimeout(context.Background(), j.Timeout)
	defer cancel()

	dc.Logger.Printf("\tJob %s has started\n", j.Name)
	go j.Execute(dc, ctx, ch)

	select {
	case <-ctx.Done():
		dc.Logger.Printf("\tJob %s has timed out: %s\n---\n", j.Name, ctx.Err())
		return fmt.Errorf("Context cancelled: %v", ctx.Err()), false, nil

	case jobResults := <-ch:
		files := j.GetFilesFromJobResult(dc, jobResults)
		if jobResults.Skipped {
			dc.Logger.Printf("\tJob %s has been skipped\n---\n", j.Name)
			return nil, true, files
		}

		for fileName, fileValue := range jobResults.Files {
			err := os.MkdirAll(filepath.Dir(fileName), os.ModePerm)
			if err != nil {
				return fmt.Errorf("MkdirAll failed: %v", err), jobResults.Skipped, files
			}
			file, _ := os.Create(fileName)
			_, err = file.Write(fileValue)
			if err != nil {
				return fmt.Errorf("Write failed: %v", err), jobResults.Skipped, files
			}
			_ = file.Close()
			dc.Logger.Printf("\tJob %s wrote %d bytes to %s\n", j.Name, len(fileValue), fileName)
		}

		if jobResults.Error != nil {
			dc.Logger.Printf("\tJob %s has failed: %s\n", j.Name, jobResults.Error)
			fmt.Printf("Files collected so far: %v\n", files)
			return jobResults.Error, false, files
		}

		dc.Logger.Printf("\tJob %s completed successfully\n---\n", j.Name)
		return nil, false, files
	}
}

func (j Job) GetFilesFromJobResult(dc *data_collector.DataCollector, jobResult JobResult) []string {
	files := make([]string, 0, len(jobResult.Files))
	for filename := range jobResult.Files {
		if len(filename) > 0 {
			packagePath := strings.TrimPrefix(filename, dc.BaseDir)
			files = append(files, packagePath)
		}
	}
	return files
}

func CommonJobList() []Job {
	jobList := []Job{
		{
			Name:    "pod-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve pod list for namespace %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "resources", namespace, "pods.json")] = jsonResult
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "collect-pods-logs",
			Timeout: time.Second * 120,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					pods, err := dc.K8sCoreClientSet.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve pod list for namespace %s: %v\n", namespace, err)
					}
					for _, pod := range pods.Items {
						for _, container := range pod.Spec.Containers {
							logFileName := filepath.Join(dc.BaseDir, "logs", namespace, fmt.Sprintf("%s__%s.txt", pod.Name, container.Name))
							bufferedLogs := dc.K8sCoreClientSet.CoreV1().Pods(namespace).GetLogs(pod.Name, &corev1.PodLogOptions{Container: container.Name})
							podLogs, err := bufferedLogs.Stream(context.TODO())
							if err != nil {
								dc.Logger.Printf("\tCould not get logs for pod %s/%s: %v\n", namespace, pod.Name, err)
							} else {
								buf := new(bytes.Buffer)
								_, err := io.Copy(buf, podLogs)
								if err != nil {
									jobResult.Error = err
									dc.Logger.Printf("\tCould not copy log buffer for pod %s/%s: %v\n", namespace, pod.Name, err)
								} else {
									jobResult.Files[logFileName] = buf.Bytes()
								}
								err = podLogs.Close()
								if err != nil {
									jobResult.Error = err
									dc.Logger.Printf("\tCould not close logs for pod %s/%s: %v\n", namespace, pod.Name, err)
								}
							}
						}
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "pv-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve persistent volumes list %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "resources", namespace, "persistentvolumes.json")] = jsonResult
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "pvc-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.CoreV1().PersistentVolumeClaims(namespace).List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve persistent volume claims list %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "resources", namespace, "persistentvolumeclaims.json")] = jsonResult
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "sc-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve storage classes list %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "resources", namespace, "storageclasses.json")] = jsonResult
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "apiresources-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.DiscoveryClient.ServerPreferredResources()
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve API resources list %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "resources", namespace, "apiresources.json")] = jsonResult
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "apiversions-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.DiscoveryClient.ServerGroups()
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve API versions list %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "resources", namespace, "apiversions.json")] = jsonResult
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "events-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.CoreV1().Events(namespace).List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve events list for namespace %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "resources", namespace, "events.json")] = jsonResult
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "configmap-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.CoreV1().ConfigMaps(namespace).List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve configmap list for namespace %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "resources", namespace, "configmaps.json")] = jsonResult
					}
				}

				ch <- jobResult
			},
		},
		{
			Name:    "service-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.CoreV1().Services(namespace).List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve services list for namespace %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "resources", namespace, "services.json")] = jsonResult
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "deployment-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.AppsV1().Deployments(namespace).List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve deployments list for namespace %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "resources", namespace, "deployments.json")] = jsonResult
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "statefulset-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.AppsV1().StatefulSets(namespace).List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve statefulsets list for namespace %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "resources", namespace, "statefulsets.json")] = jsonResult
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "daemonsets-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.AppsV1().DaemonSets(namespace).List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve daemonsets list for namespace %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "resources", namespace, "daemonsets.json")] = jsonResult
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "replicaset-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.AppsV1().ReplicaSets(namespace).List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve replicasets list for namespace %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "resources", namespace, "replicasets.json")] = jsonResult
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "lease-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.CoordinationV1().Leases(namespace).List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve leases list for namespace %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "resources", namespace, "leases.json")] = jsonResult
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "roles-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.RbacV1().Roles(namespace).List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve roles list for namespace %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "k8s", "rbac", namespace, "roles.json")] = jsonResult
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "serviceaccounts-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.CoreV1().ServiceAccounts(namespace).List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve serviceaccounts list for namespace %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "k8s", "rbac", namespace, "serviceaccounts.json")] = jsonResult
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "rolebindings-list",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					result, err := dc.K8sCoreClientSet.RbacV1().RoleBindings(namespace).List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve role bindings list for namespace %s: %v\n", namespace, err)
					} else {
						jsonResult, _ := json.MarshalIndent(result, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "k8s", "rbac", namespace, "rolebindings.json")] = jsonResult
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "k8s-version",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				result, err := dc.K8sCoreClientSet.ServerVersion()
				if err != nil {
					dc.Logger.Printf("\tCould not retrieve server version: %v\n", err)
				} else {
					jsonResult, _ := json.MarshalIndent(result, "", "  ")
					jobResult.Files[filepath.Join(dc.BaseDir, "k8s", "version.json")] = jsonResult
				}
				ch <- jobResult
			},
		},
		{
			Name:    "crd-info",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				result, err := dc.K8sCrdClientSet.ApiextensionsV1().CustomResourceDefinitions().List(ctx, metav1.ListOptions{})
				if err != nil {
					dc.Logger.Printf("\tCould not retrieve crd data: %v\n", err)
				} else {
					jsonResult, _ := json.MarshalIndent(result, "", "  ")
					jobResult.Files[filepath.Join(dc.BaseDir, "k8s", "crd.json")] = jsonResult
				}
				ch <- jobResult
			},
		},
		{
			Name:    "clusterroles-info",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				result, err := dc.K8sCoreClientSet.RbacV1().ClusterRoles().List(ctx, metav1.ListOptions{})
				if err != nil {
					dc.Logger.Printf("\tCould not retrieve clusterroles data: %v\n", err)
				} else {
					jsonResult, _ := json.MarshalIndent(result, "", "  ")
					jobResult.Files[filepath.Join(dc.BaseDir, "k8s", "rbac", "clusterroles.json")] = jsonResult
				}
				ch <- jobResult
			},
		},
		{
			Name:    "clusterroles-bindings-info",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				result, err := dc.K8sCoreClientSet.RbacV1().ClusterRoleBindings().List(ctx, metav1.ListOptions{})
				if err != nil {
					dc.Logger.Printf("\tCould not retrieve clusterroles binding data: %v\n", err)
				} else {
					jsonResult, _ := json.MarshalIndent(result, "", "  ")
					jobResult.Files[filepath.Join(dc.BaseDir, "k8s", "rbac", "clusterrolesbindings.json")] = jsonResult
				}
				ch <- jobResult
			},
		},
		{
			Name:    "nodes-info",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				result, err := dc.K8sCoreClientSet.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
				if err != nil {
					dc.Logger.Printf("\tCould not retrieve nodes information: %v\n", err)
				} else {
					jsonResult, _ := json.MarshalIndent(result, "", "  ")
					jobResult.Files[filepath.Join(dc.BaseDir, "k8s", "nodes.json")] = jsonResult
				}
				ch <- jobResult
			},
		},
		{
			Name:    "metrics-info",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				nodeMetrics, err := dc.K8sMetricsClientSet.MetricsV1beta1().NodeMetricses().List(ctx, metav1.ListOptions{})
				if err != nil {
					dc.Logger.Printf("\tCould not retrieve nodes metrics: %v\n", err)
				} else {
					jsonNodeMetrics, _ := json.MarshalIndent(nodeMetrics, "", "  ")
					jobResult.Files[filepath.Join(dc.BaseDir, "metrics", "node-resource-list.json")] = jsonNodeMetrics
				}
				for _, namespace := range dc.Namespaces {
					podMetrics, _ := dc.K8sMetricsClientSet.MetricsV1beta1().PodMetricses(namespace).List(ctx, metav1.ListOptions{})
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve pods metrics for namespace %s: %v\n", namespace, err)
					} else {
						jsonPodMetrics, _ := json.MarshalIndent(podMetrics, "", "  ")
						jobResult.Files[filepath.Join(dc.BaseDir, "metrics", namespace, "pod-resource-list.json")] = jsonPodMetrics
					}
				}
				ch <- jobResult
			},
		},
		{
			Name:    "helm-info",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				settings := dc.K8sHelmClientSet[dc.Namespaces[0]].GetSettings()
				jsonSettings, err := json.MarshalIndent(settings, "", "  ")
				if err != nil {
					dc.Logger.Printf("\tCould not retrieve helm information: %v\n", err)
				} else {
					jobResult.Files[filepath.Join(dc.BaseDir, "helm", "settings.json")] = jsonSettings
				}
				ch <- jobResult
			},
		},
		{
			Name:    "helm-deployments",
			Timeout: time.Second * 10,
			Execute: func(dc *data_collector.DataCollector, ctx context.Context, ch chan JobResult) {
				jobResult := JobResult{Files: make(map[string][]byte), Error: nil}
				for _, namespace := range dc.Namespaces {
					releases, err := dc.K8sHelmClientSet[namespace].ListDeployedReleases()
					if err != nil {
						dc.Logger.Printf("\tCould not retrieve helm deployments for namespace %s: %v\n", namespace, err)
					} else {
						for _, release := range releases {
							jsonRelease, _ := json.MarshalIndent(release, "", "  ")
							jobResult.Files[filepath.Join(dc.BaseDir, "helm", namespace, release.Name+"_release.json")] = jsonRelease
							jobResult.Files[filepath.Join(dc.BaseDir, "helm", namespace, release.Name+"_manifest.txt")] = []byte(release.Manifest)
						}
					}
				}
				ch <- jobResult
			},
		},
	}
	return jobList
}
