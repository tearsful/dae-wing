/*
 * SPDX-License-Identifier: AGPL-3.0-only
 * Copyright (c) 2023, daeuniverse Organization <team@v2raya.org>
 */

package dae

import (
	"context"
	"fmt"
	"net/netip"
	"runtime"
	"sync"

	"github.com/daeuniverse/dae/common/netutils"
	daeConfig "github.com/daeuniverse/dae/config"
	"github.com/daeuniverse/dae/control"
	"github.com/daeuniverse/dae/pkg/config_parser"
	"github.com/daeuniverse/dae/pkg/logger"
	"github.com/mohae/deepcopy"
	"github.com/sirupsen/logrus"
	"github.com/tearsful/outbound/protocol/direct"
)

var ErrControlPlaneNotInit = fmt.Errorf("control plane doesn't init yet")

type ReloadMessage struct {
	Config   *daeConfig.Config
	Callback chan<- error
}

var ChReloadConfigs = make(chan *ReloadMessage)
var GracefullyExit = make(chan struct{})
var EmptyConfig *daeConfig.Config
var c *control.ControlPlane
var onceWaitingNetwork sync.Once

func init() {
	sections, err := config_parser.Parse(`global{} routing{}`)
	if err != nil {
		panic(err)
	}
	EmptyConfig, err = daeConfig.New(sections)
	if err != nil {
		panic(err)
	}
}

func ControlPlane() (*control.ControlPlane, error) {
	if c == nil {
		return nil, ErrControlPlaneNotInit
	}
	return c, nil
}

func Run(log *logrus.Logger, conf *daeConfig.Config, externGeoDataDirs []string, disableTimestamp bool, dry bool) (err error) {
	defer close(GracefullyExit)
	// Not really run dae.
	if dry {
		log.Infoln("Dry run in api-only mode")
	dryLoop:
		for newConf := range ChReloadConfigs {
			switch newConf {
			case nil:
				break dryLoop
			default:
				newConf.Callback <- nil
			}
		}
		return nil
	}

	// New c.
	c, err = newControlPlane(log, nil, nil, conf, externGeoDataDirs)
	if err != nil {
		return err
	}

	// Serve tproxy TCP/UDP server util signals.
	var listener *control.Listener
	go func() {
		readyChan := make(chan bool, 1)
		go func() {
			<-readyChan
			log.Infoln("Ready")
		}()
		control.GetDaeNetns().With(func() error {
			if listener, err = c.ListenAndServe(readyChan, conf.Global.TproxyPort); err != nil {
				log.Errorln("ListenAndServe:", err)
			}
			return err
		})
		// Exit
		ChReloadConfigs <- nil
	}()
	reloading := false
	/* dae-wing start */
	var errReload error
	var chCallback chan<- error
	/* dae-wing end */
loop:
	for newReloadMsg := range ChReloadConfigs {
		switch newReloadMsg {
		case nil:
			/* dae-wing start */
			// We will receive nil after control plane being Closed.
			// We'll judge if we are in a reloading.
			/* dae-wing end */

			if reloading {
				if listener == nil {
					// Failed to listen. Exit.
					break loop
				}
				// Serve.
				reloading = false
				log.Warnln("[Reload] Serve")
				readyChan := make(chan bool, 1)
				go func() {
					if err := c.Serve(readyChan, listener); err != nil {
						log.Errorln("ListenAndServe:", err)
					}
					// Exit
					ChReloadConfigs <- nil
				}()
				<-readyChan
				log.Warnln("[Reload] Finished")
				/* dae-wing start */
				if chCallback != nil {
					chCallback <- errReload
				}
				/* dae-wing end */
			} else {
				// Listening error.
				break loop
			}
		default:
			// Reload signal.
			log.Warnln("[Reload] Received reload signal; prepare to reload")

			/* dae-wing start */
			newConf := newReloadMsg.Config
			/* dae-wing end */
			// New logger.
			oldLogOutput := log.Out
			log = logrus.New()
			logger.SetLogger(log, newConf.Global.LogLevel, disableTimestamp, nil)
			logger.SetLogger(logrus.StandardLogger(), newConf.Global.LogLevel, disableTimestamp, nil)
			log.SetOutput(oldLogOutput) // FIXME: THIS IS A HACK.
			logrus.SetOutput(oldLogOutput)

			// Match dae-core non-staged reload: free the DNS bind before the
			// candidate Start(). Otherwise the new plane logs a bind failure,
			// continues, then old Close stops the only working listener and
			// local DNS stays down after an apparently successful reload.
			if err := c.StopDNSListener(); err != nil {
				log.WithError(err).Warnln("[Reload] Failed to stop previous DNS listener")
			}

			// New control plane.
			obj := c.EjectBpf()
			// Non-staged wing reload: drop previous TCX link fds so the
			// candidate can Attach on dae0peer/netkit (sole-slot EEXIST).
			// BPF objects stay in obj; ReviveAfterFailedReload rebinds on failure.
			if releaseErr := c.ReleaseTCHooksAfterEject(); releaseErr != nil {
				log.WithError(releaseErr).Warnln("[Reload] Failed to release previous TC hooks after BPF eject")
			}
			var dnsCache map[string]*control.DnsCache
			if conf.Dns.IpVersionPrefer == newConf.Dns.IpVersionPrefer {
				// Only keep dns cache when ip version preference not change.
				dnsCache = c.CloneDnsCache()
			}
			log.Warnln("[Reload] Load new control plane")
			newC, err := newControlPlane(log, obj, dnsCache, newConf, externGeoDataDirs)
			if err != nil {
				/* dae-wing start */
				errReload = err
				/* dae-wing end */

				log.WithFields(logrus.Fields{
					"err": err,
				}).Errorln("[Reload] Failed to reload; try to roll back configuration")
				// Candidate Close/abort may leave dae0peer orphans; re-purge
				// before building the rollback generation or reviving.
				if releaseErr := c.ReleaseTCHooksAfterEject(); releaseErr != nil {
					log.WithError(releaseErr).Warnln("[Reload] Failed to re-purge TC orphans before rollback")
				}
				// Load last config back.
				newC, err = newControlPlane(log, obj, dnsCache, conf, externGeoDataDirs)
				if err != nil {
					// Do NOT Fatalln: that crash-loops supervisord and takes down
					// the :2023 panel. Reinstate BPF + interface manager on the
					// previous plane so operators can fix the bad config from the UI.
					// EjectBpf closes ifmgr; InjectBpf alone would leave hotplug dead.
					if releaseErr := c.ReleaseTCHooksAfterEject(); releaseErr != nil {
						log.WithError(releaseErr).Warnln("[Reload] Failed to re-purge TC orphans before revive")
					}
					if reviveErr := c.ReviveAfterFailedReload(obj); reviveErr != nil {
						log.WithFields(logrus.Fields{
							"err":        err,
							"revive_err": reviveErr,
						}).Errorln("[Reload] Failed to roll back; also failed to fully revive previous plane")
						if newReloadMsg.Callback != nil {
							newReloadMsg.Callback <- fmt.Errorf("reload failed and rollback failed: %w", err)
						}
					} else {
						log.WithFields(logrus.Fields{
							"err": err,
						}).Errorln("[Reload] Failed to roll back; keeping previous control plane")
						if newReloadMsg.Callback != nil {
							newReloadMsg.Callback <- fmt.Errorf("reload failed; kept previous control plane: %w", err)
						}
					}
					continue
				}
				newConf = conf
				log.Errorln("[Reload] Last reload failed; rolled back configuration")
			} else {
				log.Warnln("[Reload] Stopped old control plane")

				/* dae-wing start */
				errReload = nil
				/* dae-wing end */
			}

			// Shared-BPF maintenance CAS needs the predecessor peer. Construction
			// deliberately skips activation for shared reloads; link then activate
			// before retiring the old plane.
			if err := c.LinkRoutingEpochPeer(newC); err != nil {
				log.WithError(err).Errorln("[Reload] Failed to link routing epoch peers")
				// Candidate already PublishRoutingEpoch + commitBpfHookFlip'd;
				// Close alone would delete live LPM. Revert first, then revive.
				if abandonErr := newC.AbandonSharedBpfReloadCandidate(); abandonErr != nil {
					log.WithError(abandonErr).Warnln("[Reload] Failed to abandon published candidate after peer link error")
				}
				if releaseErr := c.ReleaseTCHooksAfterEject(); releaseErr != nil {
					log.WithError(releaseErr).Warnln("[Reload] Failed to re-purge TC orphans after peer link failure")
				}
				if reviveErr := c.ReviveAfterFailedReload(obj); reviveErr != nil {
					log.WithFields(logrus.Fields{"err": err, "revive_err": reviveErr}).
						Errorln("[Reload] Peer link failed; also failed to revive previous plane")
					if newReloadMsg.Callback != nil {
						newReloadMsg.Callback <- fmt.Errorf("reload peer link failed and revive failed: %w", err)
					}
				} else if newReloadMsg.Callback != nil {
					newReloadMsg.Callback <- fmt.Errorf("reload peer link failed; kept previous control plane: %w", err)
				}
				continue
			}
			if err := newC.ActivateBpfMaintenance(); err != nil {
				log.WithError(err).Errorln("[Reload] Failed to activate BPF maintenance runtime")
				// Keep peer linked through revert so ActiveRoutingEpochMap
				// cache invalidation covers both generations, then abandon.
				if abandonErr := newC.AbandonSharedBpfReloadCandidate(); abandonErr != nil {
					log.WithError(abandonErr).Warnln("[Reload] Failed to abandon published candidate after maintenance activate error")
				}
				if releaseErr := c.ReleaseTCHooksAfterEject(); releaseErr != nil {
					log.WithError(releaseErr).Warnln("[Reload] Failed to re-purge TC orphans after maintenance activate failure")
				}
				if reviveErr := c.ReviveAfterFailedReload(obj); reviveErr != nil {
					log.WithFields(logrus.Fields{"err": err, "revive_err": reviveErr}).
						Errorln("[Reload] Maintenance activate failed; also failed to revive previous plane")
					if newReloadMsg.Callback != nil {
						newReloadMsg.Callback <- fmt.Errorf("reload maintenance activate failed and revive failed: %w", err)
					}
				} else if newReloadMsg.Callback != nil {
					newReloadMsg.Callback <- fmt.Errorf("reload maintenance activate failed; kept previous control plane: %w", err)
				}
				continue
			}

			// Inject bpf objects into the new control plane life-cycle.
			newC.InjectBpf(obj)

			// Prepare new context.
			oldC := c
			c = newC
			conf = newConf
			reloading = true
			/* dae-wing start */
			chCallback = newReloadMsg.Callback
			/* dae-wing end */

			// Ready to close.
			oldC.Close()
		}
	}
	if e := c.Close(); e != nil {
		return fmt.Errorf("close control plane: %w", e)
	}
	return nil
}

func newControlPlane(log *logrus.Logger, bpf interface{}, dnsCache map[string]*control.DnsCache, conf *daeConfig.Config, externGeoDataDirs []string) (c *control.ControlPlane, err error) {

	// Print configuration.
	if log.IsLevelEnabled(logrus.DebugLevel) {
		bConf, _ := conf.Marshal(2)
		log.Debugln(string(bConf))
	}

	// Deep copy to prevent modification.
	conf = deepcopy.Copy(conf).(*daeConfig.Config)

	// Generation-scoped direct dialers and system resolver. A bad
	// fallback_resolver is an error, not a panic.
	fallbackResolver, err := netip.ParseAddrPort(conf.Global.FallbackResolver)
	if err != nil {
		return nil, fmt.Errorf("fallback_resolver %q: %w", conf.Global.FallbackResolver, err)
	}
	directDialers := direct.NewDirectDialers(conf.Global.FallbackResolver)
	systemDNSResolver := netutils.NewSystemDNSResolver(fallbackResolver)

	if !conf.Global.DisableWaitingNetwork && len(conf.Global.WanInterface) > 0 {
		// Wait for network for WAN ready.
		onceWaitingNetwork.Do(func() {
			WaitForNetwork(log, directDialers.Symmetric)
		})
	}

	/// Get subscription -> nodeList mapping.
	subscriptionToNodeList := map[string][]string{}
	if len(conf.Node) > 0 {
		for _, node := range conf.Node {
			subscriptionToNodeList[""] = append(subscriptionToNodeList[""], string(node))
		}
	}
	if len(conf.Subscription) > 0 {
		return nil, fmt.Errorf("daeConfig.subscription is not supported")
	}

	if err = preprocessWanInterfaceAuto(conf); err != nil {
		return nil, err
	}

	// New dae control plane (kdae options-based constructor).
	// Match dae-core cmd: shared BPF handoff must run as a reload generation
	// so flip/epoch bookkeeping stays consistent with the surviving plane.
	c, err = control.NewControlPlaneWithContextOptions(
		context.Background(),
		log,
		bpf,
		dnsCache,
		subscriptionToNodeList,
		conf.Group,
		&conf.Routing,
		&conf.Global,
		&conf.Dns,
		externGeoDataDirs,
		control.ControlPlaneBuildOptions{
			DirectDialer:         directDialers.Symmetric,
			FullconeDirectDialer: directDialers.Fullcone,
			SystemDNSResolver:    systemDNSResolver,
			IsReload:             bpf != nil,
		},
	)
	if err != nil {
		return nil, err
	}
	// Call GC to release memory.
	runtime.GC()

	return c, nil
}
