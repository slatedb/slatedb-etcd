package downstream

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"k8s.io/apimachinery/pkg/api/apitesting"
	"k8s.io/apimachinery/pkg/util/version"
	examplev1 "k8s.io/apiserver/pkg/apis/example/v1"
	"k8s.io/apiserver/pkg/features"
	"k8s.io/apiserver/pkg/storage"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
	"k8s.io/apiserver/pkg/storage/value/encrypt/identity"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/component-base/featuregate"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
)

func address(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := l.Addr().String()
	require.NoError(t, l.Close())
	return address
}

// backend starts three service members or one reference etcd. A positive progress value sets
// the idle Watch progress interval.
func backend(t *testing.T, kind string, progress time.Duration) *clientv3.Client {
	t.Helper()
	var endpoints []string
	if kind == "etcd" {
		config := embed.NewConfig()
		config.Dir = t.TempDir()
		config.LogLevel = "error"
		clientURL, _ := url.Parse("http://" + address(t))
		peerURL, _ := url.Parse("http://" + address(t))
		config.ListenClientUrls, config.AdvertiseClientUrls = []url.URL{*clientURL}, []url.URL{*clientURL}
		config.ListenPeerUrls, config.AdvertisePeerUrls = []url.URL{*peerURL}, []url.URL{*peerURL}
		config.InitialCluster = config.InitialClusterFromName(config.Name)
		if progress > 0 {
			config.WatchProgressNotifyInterval = progress
		}
		server, err := embed.StartEtcd(config)
		require.NoError(t, err)
		t.Cleanup(server.Close)
		select {
		case <-server.Server.ReadyNotify():
		case <-time.After(15 * time.Second):
			t.Fatal("reference etcd did not start")
		}
		endpoints = []string{clientURL.String()}
	} else {
		if configured := os.Getenv("SLATEDB_DOWNSTREAM_ENDPOINTS"); configured != "" {
			endpoints = strings.Split(configured, ",")
		} else {
			binary := os.Getenv("SLATEDB_ETCD_BINARY")
			if binary == "" {
				binary = "../../target/release/slatedb-etcd"
			}
			binary, err := filepath.Abs(binary)
			require.NoError(t, err)
			root := t.TempDir()
			for i := 0; i < 3; i++ {
				endpoints = append(endpoints, address(t))
			}
			// Three members run in shared state mode on the RustFS server of
			// scripts/check-compat.py, with a prefix for this cluster only.
			s3, bucket := os.Getenv("SLATEDB_S3_TEST_ENDPOINT"), os.Getenv("SLATEDB_S3_TEST_BUCKET")
			require.True(t, s3 != "" && bucket != "", "run scripts/check-compat.py --suite downstream")
			// A temporary directory name repeats across tests, so the prefix takes a random part.
			random := make([]byte, 8)
			_, err = rand.Read(random)
			require.NoError(t, err)
			prefix := "downstream/" + hex.EncodeToString(random)
			// This module cannot import the compat test package. Its flags copy `storeFlags` in
			// tests/compat/compat_test.go and `shared_args` in scripts/rustfs_fixture.py.
			flags := []string{"--s3-bucket", bucket, "--s3-prefix", prefix,
				"--s3-endpoint", s3}
			if strings.HasPrefix(s3, "http://") {
				flags = append(flags, "--s3-allow-http")
			}
			if progress > 0 {
				flags = append(flags, "--watch-progress-notify-interval", progress.String())
			}
			for i, endpoint := range endpoints {
				args := []string{"--id", fmt.Sprint(i + 1), "--listen", endpoint,
					"--cluster-id", filepath.Base(root), "--dir", filepath.Join(root, fmt.Sprint(i+1))}
				args = append(args, flags...)
				for j, peer := range endpoints {
					args = append(args, "--peer", fmt.Sprintf("%d=%s", j+1, peer))
				}
				cmd := exec.Command(binary, args...)
				log, err := os.Create(filepath.Join(root, fmt.Sprintf("node-%d.log", i+1)))
				require.NoError(t, err)
				cmd.Stdout, cmd.Stderr = log, log
				require.NoError(t, cmd.Start())
				t.Cleanup(func() {
					cmd.Process.Kill()
					cmd.Wait()
					log.Close()
					if t.Failed() {
						// The cluster serves later tests too, so the end of the log can miss the cause.
						data, err := os.ReadFile(log.Name())
						lines := regexp.MustCompile(`(?m)^.*(WARN|ERROR|panicked|Raft state changed).*$`).FindAll(data, 200)
						t.Logf("%s (read error: %v):\n%s", log.Name(), err, bytes.Join(lines, []byte("\n")))
					}
				})
			}
		}
	}
	client, err := clientv3.New(clientv3.Config{Endpoints: endpoints, DialTimeout: 5 * time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := client.Get(ctx, "ready")
		return err == nil
	}, 20*time.Second, 50*time.Millisecond)
	return client
}

// Each backend kind is a separate cluster.
const (
	defaultBackend = iota
	// progressBackend sends idle Watch progress each second, as upstream TestProgressNotify sets.
	progressBackend
	// freshBackend is a new cluster for one case only. The case watches from revision 1, which
	// needs a history without compaction and without the events of other cases.
	freshBackend
)

// storageCase calls one original Kubernetes storage test. The gates function sets feature gates
// before the case creates its store.
type storageCase struct {
	name    string
	gates   func(*testing.T)
	backend int
	run     func(*testing.T, *env)
}

// Call Kubernetes' original storage tests against its real etcd3 store and its watch cache.
func TestKubernetesStorage(t *testing.T) {
	// The cases delete every key and need clusters with their own settings. They run only on
	// clusters that this suite creates, never on supplied endpoints.
	if os.Getenv("SLATEDB_DOWNSTREAM_ENDPOINTS") != "" {
		t.Fatal("unset SLATEDB_DOWNSTREAM_ENDPOINTS: the storage cases delete every key")
	}
	for _, kind := range []string{"service", "etcd"} {
		t.Run(kind, func(t *testing.T) {
			apis := map[int]*clientv3.Client{}
			for _, test := range storageCases() {
				if test.backend != freshBackend && apis[test.backend] == nil {
					progress := time.Duration(0)
					if test.backend == progressBackend {
						progress = time.Second
					}
					apis[test.backend] = backend(t, kind, progress)
				}
				api := apis[test.backend]
				t.Run(test.name, func(t *testing.T) {
					if test.gates != nil {
						test.gates(t)
					}
					if test.backend == freshBackend {
						api = backend(t, kind, 0)
					}
					test.run(t, newEnv(t, api))
				})
			}
		})
	}
}

func gate(feature featuregate.Feature, enabled bool) func(*testing.T) {
	return func(t *testing.T) {
		featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, feature, enabled)
	}
}

// etcd3Case calls a test with the store of pkg/storage/etcd3/store_test.go.
func etcd3Case(name string, run func(context.Context, *testing.T, storage.Interface)) storageCase {
	return storageCase{name: "etcd3/" + name, run: func(t *testing.T, e *env) {
		run(e.ctx, t, e.etcd3(t))
	}}
}

// cacherCase calls a test with the cacher of pkg/storage/cacher/cacher_test.go.
func cacherCase(name string, run func(context.Context, *testing.T, storage.Interface),
	opts ...cacherOption) storageCase {
	return storageCase{name: "cacher/" + name, run: func(t *testing.T, e *env) {
		run(e.ctx, t, e.cacher(t, opts...))
	}}
}

func storageCases() []storageCase {
	cases := []storageCase{
		// pkg/storage/etcd3/store_test.go
		{name: "etcd3/Create", run: func(t *testing.T, e *env) {
			codec := apitesting.TestCodec(codecs, examplev1.SchemeGroupVersion)
			storagetesting.RunTestCreate(e.ctx, t, e.etcd3(t), checkStorageInvariants(e.api, codec))
		}},
		etcd3Case("CreateWithTTL", storagetesting.RunTestCreateWithTTL),
		etcd3Case("CreateWithKeyExist", storagetesting.RunTestCreateWithKeyExist),
		etcd3Case("Get", storagetesting.RunTestGet),
		etcd3Case("UnconditionalDelete", storagetesting.RunTestUnconditionalDelete),
		etcd3Case("ConditionalDelete", storagetesting.RunTestConditionalDelete),
		etcd3Case("DeleteWithSuggestion", storagetesting.RunTestDeleteWithSuggestion),
		etcd3Case("DeleteWithSuggestionAndConflict", storagetesting.RunTestDeleteWithSuggestionAndConflict),
		etcd3Case("DeleteWithSuggestionOfDeletedObject",
			storagetesting.RunTestDeleteWithSuggestionOfDeletedObject),
		etcd3Case("ValidateDeletionWithSuggestion", storagetesting.RunTestValidateDeletionWithSuggestion),
		etcd3Case("ValidateDeletionWithOnlySuggestionValid",
			storagetesting.RunTestValidateDeletionWithOnlySuggestionValid),
		etcd3Case("DeleteWithConflict", storagetesting.RunTestDeleteWithConflict),
		etcd3Case("PreconditionalDeleteWithSuggestion", storagetesting.RunTestPreconditionalDeleteWithSuggestion),
		etcd3Case("PreconditionalDeleteWithSuggestionPass",
			storagetesting.RunTestPreconditionalDeleteWithOnlySuggestionPass),
		etcd3Case("ListPaging", storagetesting.RunTestListPaging),
		{name: "etcd3/GetListNonRecursive", run: func(t *testing.T, e *env) {
			storagetesting.RunTestGetListNonRecursive(e.ctx, t, increaseRV(e.api), e.etcd3(t))
		}},
		etcd3Case("GetListRecursivePrefix", storagetesting.RunTestGetListRecursivePrefix),
		{name: "etcd3/GuaranteedUpdate", run: func(t *testing.T, e *env) {
			codec := apitesting.TestCodec(codecs, examplev1.SchemeGroupVersion)
			storagetesting.RunTestGuaranteedUpdate(e.ctx, t, e.etcd3(t), checkStorageInvariants(e.api, codec))
		}},
		etcd3Case("GuaranteedUpdateWithTTL", storagetesting.RunTestGuaranteedUpdateWithTTL),
		{name: "etcd3/GuaranteedUpdateChecksStoredData", run: func(t *testing.T, e *env) {
			storagetesting.RunTestGuaranteedUpdateChecksStoredData(e.ctx, t, e.etcd3(t))
		}},
		etcd3Case("GuaranteedUpdateWithConflict", storagetesting.RunTestGuaranteedUpdateWithConflict),
		etcd3Case("GuaranteedUpdateWithSuggestionAndConflict",
			storagetesting.RunTestGuaranteedUpdateWithSuggestionAndConflict),
		{name: "etcd3/TransformationFailure", run: func(t *testing.T, e *env) {
			storagetesting.RunTestTransformationFailure(e.ctx, t, e.etcd3(t))
		}},
		{name: "etcd3/List", run: func(t *testing.T, e *env) {
			s := e.etcd3(t)
			storagetesting.RunTestList(e.ctx, t, s, compactStorage(s, e.api), false, e.recorder())
		}},
		{name: "etcd3/ConsistentList", run: func(t *testing.T, e *env) {
			storagetesting.RunTestConsistentList(e.ctx, t, e.etcd3(t), increaseRV(e.api), false, true, false)
		}},
		{name: "etcd3/CompactRevision", gates: gate(features.ListFromCacheSnapshot, true),
			run: func(t *testing.T, e *env) {
				s := e.etcd3(t)
				storagetesting.RunTestCompactRevision(e.ctx, t, s, increaseRV(e.api), compactStorage(s, e.api))
			}},
		{name: "etcd3/ListContinuation", run: func(t *testing.T, e *env) {
			s := e.etcd3(t)
			storagetesting.RunTestListContinuation(e.ctx, t, s,
				checkStorageCallsInvariants(s.prefix, e.client.KV.(*storagetesting.KVRecorder)))
		}},
		{name: "etcd3/ListPaginationRareObject", gates: gate(features.ListFromCacheSnapshot, false),
			run: func(t *testing.T, e *env) {
				s := e.etcd3(t)
				storagetesting.RunTestListPaginationRareObject(e.ctx, t, s,
					checkStorageCallsInvariants(s.prefix, e.client.KV.(*storagetesting.KVRecorder)))
			}},
		{name: "etcd3/ListContinuationWithFilter", run: func(t *testing.T, e *env) {
			s := e.etcd3(t)
			storagetesting.RunTestListContinuationWithFilter(e.ctx, t, s,
				checkStorageCallsInvariants(s.prefix, e.client.KV.(*storagetesting.KVRecorder)))
		}},
		etcd3Case("NamespaceScopedList", storagetesting.RunTestNamespaceScopedList),
		{name: "etcd3/ListInconsistentContinuation", run: func(t *testing.T, e *env) {
			s := e.etcd3(t)
			storagetesting.RunTestListInconsistentContinuation(e.ctx, t, s, compactStorage(s, e.api))
		}},
		{name: "etcd3/ListResourceVersionMatch", run: func(t *testing.T, e *env) {
			storagetesting.RunTestListResourceVersionMatch(e.ctx, t, e.etcd3(t))
		}},
	}
	for _, size := range []bool{true, false} {
		cases = append(cases, storageCase{
			name:  fmt.Sprintf("etcd3/Stats/SizeBasedListCostEstimate=%v", size),
			gates: gate(features.SizeBasedListCostEstimate, size),
			run: func(t *testing.T, e *env) {
				s := e.etcd3(t)
				s.SetKeysFunc(keysFunc(e.api))
				storagetesting.RunTestStats(e.ctx, t, s, apitesting.TestCodec(codecs, examplev1.SchemeGroupVersion),
					s.prefix, size)
			},
		})
	}
	cases = append(cases, []storageCase{
		// pkg/storage/etcd3/watcher_test.go
		etcd3Case("Watch", storagetesting.RunTestWatch),
		etcd3Case("ClusterScopedWatch", storagetesting.RunTestClusterScopedWatch),
		etcd3Case("NamespaceScopedWatch", storagetesting.RunTestNamespaceScopedWatch),
		etcd3Case("DeleteTriggerWatch", storagetesting.RunTestDeleteTriggerWatch),
		{name: "etcd3/WatchFromZero", run: func(t *testing.T, e *env) {
			s := e.etcd3(t)
			storagetesting.RunTestWatchFromZero(e.ctx, t, s, compactStorage(s, e.api))
		}},
		etcd3Case("WatchFromNoneZero", storagetesting.RunTestWatchFromNonZero),
		etcd3Case("DelayedWatchDelivery", storagetesting.RunTestDelayedWatchDelivery),
		{name: "etcd3/WatchError", run: func(t *testing.T, e *env) {
			storagetesting.RunTestWatchError(e.ctx, t, e.etcd3(t))
		}},
		etcd3Case("WatchContextCancel", storagetesting.RunTestWatchContextCancel),
		etcd3Case("WatcherTimeout", storagetesting.RunTestWatcherTimeout),
		etcd3Case("WatchDeleteEventObjectHaveLatestRV", storagetesting.RunTestWatchDeleteEventObjectHaveLatestRV),
		etcd3Case("WatchInitializationSignal", storagetesting.RunTestWatchInitializationSignal),
		{name: "etcd3/ProgressNotify", backend: progressBackend, run: func(t *testing.T, e *env) {
			storagetesting.RunOptionalTestProgressNotify(e.ctx, t, e.etcd3(t), increaseRV(e.api))
		}},
		{name: "etcd3/WatchWithUnsafeDelete", gates: gate(features.AllowUnsafeMalformedObjectDeletion, true),
			run: func(t *testing.T, e *env) {
				storagetesting.RunTestWatchWithUnsafeDelete(e.ctx, t, e.etcd3(t))
			}},
		{name: "etcd3/WatchDispatchBookmarkEvents", backend: progressBackend, run: func(t *testing.T, e *env) {
			storagetesting.RunTestWatchDispatchBookmarkEvents(e.ctx, t, e.etcd3(t), false)
		}},
		etcd3Case("SendInitialEventsBackwardCompatibility", storagetesting.RunSendInitialEventsBackwardCompatibility),
		{name: "etcd3/EtcdWatchSemantics", backend: freshBackend, run: func(t *testing.T, e *env) {
			storagetesting.RunWatchSemantics(e.ctx, t, e.etcd3(t))
		}},
		{name: "etcd3/EtcdWatchSemanticsWithConcurrentDecode", backend: freshBackend,
			gates: gate(features.ConcurrentWatchObjectDecode, true), run: func(t *testing.T, e *env) {
				storagetesting.RunWatchSemantics(e.ctx, t, e.etcd3(t))
			}},
		etcd3Case("EtcdWatchSemanticInitialEventsExtended", storagetesting.RunWatchSemanticInitialEventsExtended),
		etcd3Case("WatchListMatchSingle", storagetesting.RunWatchListMatchSingle),
		{name: "etcd3/WatchErrorEventIsBlockingFurtherEvent", run: func(t *testing.T, e *env) {
			storagetesting.RunWatchErrorIsBlockingFurtherEvents(e.ctx, t, e.etcd3(t))
		}},

		// pkg/storage/cacher/cacher_test.go
		cacherCase("Create", func(ctx context.Context, t *testing.T, s storage.Interface) {
			// The cacher passes object creation to the underlying storage.
			storagetesting.RunTestCreate(ctx, t, s, func(context.Context, *testing.T, string) {})
		}),
		cacherCase("CreateWithTTL", storagetesting.RunTestCreateWithTTL),
		cacherCase("CreateWithKeyExist", storagetesting.RunTestCreateWithKeyExist),
		cacherCase("Get", storagetesting.RunTestGet),
		cacherCase("UnconditionalDelete", storagetesting.RunTestUnconditionalDelete),
		cacherCase("ConditionalDelete", storagetesting.RunTestConditionalDelete),
		cacherCase("DeleteWithSuggestion", storagetesting.RunTestDeleteWithSuggestion),
		cacherCase("DeleteWithSuggestionAndConflict", storagetesting.RunTestDeleteWithSuggestionAndConflict),
		cacherCase("DeleteWithSuggestionOfDeletedObject",
			storagetesting.RunTestDeleteWithSuggestionOfDeletedObject),
		cacherCase("ValidateDeletionWithSuggestion", storagetesting.RunTestValidateDeletionWithSuggestion),
		cacherCase("ValidateDeletionWithOnlySuggestionValid",
			storagetesting.RunTestValidateDeletionWithOnlySuggestionValid),
		cacherCase("DeleteWithConflict", storagetesting.RunTestDeleteWithConflict),
		cacherCase("PreconditionalDeleteWithSuggestion", storagetesting.RunTestPreconditionalDeleteWithSuggestion),
		cacherCase("PreconditionalDeleteWithSuggestionPass",
			storagetesting.RunTestPreconditionalDeleteWithOnlySuggestionPass),
		cacherCase("ListPaging", storagetesting.RunTestListPaging),
	}...)
	for _, consistentRead := range []bool{true, false} {
		for _, snapshot := range []bool{true, false} {
			gates := func(t *testing.T) {
				featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate,
					features.ListFromCacheSnapshot, snapshot)
				if !consistentRead {
					featuregatetesting.SetFeatureGateEmulationVersionDuringTest(t, utilfeature.DefaultFeatureGate,
						version.MustParse("1.33"))
					featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate,
						features.ConsistentListFromCache, false)
				}
			}
			prefix := fmt.Sprintf("cacher/Lists/ConsistentListFromCache=%v,ListFromCacheSnapshot=%v/",
				consistentRead, snapshot)
			cases = append(cases,
				storageCase{name: prefix + "List", gates: gates, run: func(t *testing.T, e *env) {
					c := e.cacher(t)
					storagetesting.RunTestList(e.ctx, t, c, c.compact(e.api), true, e.recorder())
				}},
				storageCase{name: prefix + "ConsistentList", gates: gates, run: func(t *testing.T, e *env) {
					storagetesting.RunTestConsistentList(e.ctx, t, e.cacher(t), increaseRV(e.api), true,
						consistentRead, snapshot)
				}},
				storageCase{name: prefix + "GetListNonRecursive", gates: gates, run: func(t *testing.T, e *env) {
					storagetesting.RunTestGetListNonRecursive(e.ctx, t, increaseRV(e.api), e.cacher(t))
				}})
		}
	}
	noCalls := func(*testing.T, uint64, uint64) {}
	cases = append(cases, []storageCase{
		{name: "cacher/CompactRevision", gates: gate(features.ListFromCacheSnapshot, true),
			run: func(t *testing.T, e *env) {
				c := e.cacher(t)
				storagetesting.RunTestCompactRevision(e.ctx, t, c, increaseRV(e.api), c.compact(e.api))
			}},
		cacherCase("GetListRecursivePrefix", storagetesting.RunTestGetListRecursivePrefix),
		// The cacher passes pagination calls to the underlying storage.
		cacherCase("ListContinuation", func(ctx context.Context, t *testing.T, s storage.Interface) {
			storagetesting.RunTestListContinuation(ctx, t, s, noCalls)
		}),
		cacherCase("ListPaginationRareObject", func(ctx context.Context, t *testing.T, s storage.Interface) {
			storagetesting.RunTestListPaginationRareObject(ctx, t, s, noCalls)
		}),
		cacherCase("ListContinuationWithFilter", func(ctx context.Context, t *testing.T, s storage.Interface) {
			storagetesting.RunTestListContinuationWithFilter(ctx, t, s, noCalls)
		}),
		cacherCase("NamespaceScopedList", storagetesting.RunTestNamespaceScopedList, withNodeNameAndNamespaceIndex),
		cacherCase("GuaranteedUpdateWithTTL", storagetesting.RunTestGuaranteedUpdateWithTTL),
		cacherCase("GuaranteedUpdateWithConflict", storagetesting.RunTestGuaranteedUpdateWithConflict),
		cacherCase("GuaranteedUpdateWithSuggestionAndConflict",
			storagetesting.RunTestGuaranteedUpdateWithSuggestionAndConflict),
	}...)
	for _, size := range []bool{true, false} {
		cases = append(cases, storageCase{
			name:  fmt.Sprintf("cacher/Stats/SizeBasedListCostEstimate=%v", size),
			gates: gate(features.SizeBasedListCostEstimate, size),
			run: func(t *testing.T, e *env) {
				storagetesting.RunTestStats(e.ctx, t, e.cacher(t), codecs.LegacyCodec(examplev1.SchemeGroupVersion),
					identity.NewEncryptCheckTransformer(), size)
			},
		})
	}
	return append(cases, []storageCase{
		cacherCase("Watch", storagetesting.RunTestWatch),
		cacherCase("DeleteTriggerWatch", storagetesting.RunTestDeleteTriggerWatch),
		cacherCase("WatchFromNonZero", storagetesting.RunTestWatchFromNonZero),
		cacherCase("DelayedWatchDelivery", storagetesting.RunTestDelayedWatchDelivery),
		cacherCase("WatcherTimeout", storagetesting.RunTestWatcherTimeout),
		cacherCase("WatchDeleteEventObjectHaveLatestRV", storagetesting.RunTestWatchDeleteEventObjectHaveLatestRV),
		cacherCase("WatchInitializationSignal", storagetesting.RunTestWatchInitializationSignal),
		cacherCase("ClusterScopedWatch", storagetesting.RunTestClusterScopedWatch,
			withClusterScopedKeyFunc, withNodeNameAndNamespaceIndex),
		cacherCase("NamespaceScopedWatch", storagetesting.RunTestNamespaceScopedWatch, withNodeNameAndNamespaceIndex),
		cacherCase("WatchDispatchBookmarkEvents", func(ctx context.Context, t *testing.T, s storage.Interface) {
			storagetesting.RunTestWatchDispatchBookmarkEvents(ctx, t, s, true)
		}),
		cacherCase("WatchBookmarksWithCorrectResourceVersion",
			storagetesting.RunTestOptionalWatchBookmarksWithCorrectResourceVersion),
		cacherCase("SendInitialEventsBackwardCompatibility", storagetesting.RunSendInitialEventsBackwardCompatibility),
		{name: "cacher/WatchSemantics", backend: freshBackend, run: func(t *testing.T, e *env) {
			storagetesting.RunWatchSemantics(context.TODO(), t, e.cacherWithCreateWrapper(t))
		}},
		{name: "cacher/WatchSemanticInitialEventsExtended", run: func(t *testing.T, e *env) {
			storagetesting.RunWatchSemanticInitialEventsExtended(context.TODO(), t, e.cacherWithCreateWrapper(t))
		}},
		{name: "cacher/WatchListMatchSingle", run: func(t *testing.T, e *env) {
			storagetesting.RunWatchListMatchSingle(context.TODO(), t, e.cacherWithCreateWrapper(t))
		}},
	}...)
}
