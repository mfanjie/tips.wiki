todo:
network configure, etcd interaction, service, rc
cmd/kubelet/app/server.go
Run(){
	RunKubelet(){
		makePodSourceConfig(){
			config.NewSourceFile(kc.ConfigFile, kc.NodeName, kc.FileCheckFrequency, cfg.Channel(kubetypes.FileSource))
			config.NewSourceURL(kc.ManifestURL, kc.ManifestURLHeader, kc.NodeName, kc.HTTPCheckFrequency, cfg.Channel(kubetypes.HTTPSource))
			config.NewSourceApiserver(kc.KubeClient, kc.NodeName, cfg.Channel(kubetypes.ApiserverSource))
		}
		CreateAndInitKubelet(){
			k, err = kubelet.NewMainKubelet(){
			}
		}
	}
	select{}
}
kubelet/kubelet.go
NewMainKubelet(){
	//init docker client
	//init kubelet
	//init runtime, docker or rocket
	klet.podWorkers = newPodWorkers(runtimeCache, klet.syncPod, recorder, klet.workQueue, klet.resyncInterval, backOffPeriod){
	}
}
func (kl *Kubelet) syncPod(){
//get podstatus
err = kl.containerRuntime.SyncPod(pod, apiPodStatus, podStatus, pullSecrets, kl.backOff)
}

dockertools/manager.go
// DockerManager implements the Runtime interface.
var _ kubecontainer.Runtime = &DockerManager{}
SyncPod{
containerChanges, err := dm.computePodContainerChanges(pod, podStatus)
//create containers if first start
dm.createPodInfraContainer(pod){
	dm.runContainerInPod(){
		dm.runContainer(){
			dm.client.CreateContainer(dockerOpts)
		}
	}
}
// Call the networking plugin
err = dm.networkPlugin.SetUpPod(pod.Namespace, pod.Name, podInfraContainerID)
//setup network
//start user container
dm.runContainerInPod(pod, container, namespaceMode, namespaceMode, getPidMode(pod), restartCount)
}
pkg/executor/service.go
func (kl *executorKubelet) Run(){
util.Until(func() { kl.Kubelet.Run(closableUpdates) }, 0, kl.executorDone)	
}
pkg/kubelet/kubelet.go
func (kl *Kubelet) Run(updates <-chan kubetypes.PodUpdate) {
	// Start component sync loops.
	kl.statusManager.Start()
	// Start the pod lifecycle event generator.
	kl.pleg.Start()
	kl.syncLoop(updates, kl){
		if !kl.syncLoopIteration(updates, handler, syncTicker.C, housekeepingTicker.C, plegCh) {
			case kubetypes.ADD:
			   handler.HandlePodAdditions(u.Pods){
				kl.dispatchWork(pod, kubetypes.SyncPodCreate, mirrorPod, start){
					kl.podWorkers.UpdatePod(pod, mirrorPod, syncType, func(){
						p.managePodLoop(podUpdates){
							err = p.syncPodFn(newWork.pod, newWork.mirrorPod, kubecontainer.Pods(pods).FindPodByID(newWork.pod.UID), newWork.updateType)
						}
					}
				}
			}
			case kubetypes.UPDATE:
			   handler.HandlePodUpdates(u.Pods)
			case kubetypes.REMOVE:
			   handler.HandlePodDeletions(u.Pods)
			case kubetypes.SET:
			   glog.Errorf("Kubelet does not support snapshot update")
			}
		}
	}
}
pkg/kubelet/status/manager.go
func (m *manager) Start() {
go util.Forever(func() {
   select {
   case syncRequest := <-m.podStatusChannel:
      m.syncPod(syncRequest.podUID, syncRequest.status)
   case <-syncTicker:
      m.syncBatch()
   }
}, 0)
}
func (m *manager) syncPod(uid types.UID, status versionedPodStatus) {
pod, err = m.kubeClient.Pods(pod.Namespace).UpdateStatus(pod)
}
pkg/client/unversioned/pods.go
func (c *pods) UpdateStatus(pod *api.Pod) (result *api.Pod, err error) {
   result = &api.Pod{}
   err = c.r.Put().Namespace(c.ns).Resource("pods").Name(pod.Name).SubResource("status").Body(pod).Do().Into(result)
   return
}