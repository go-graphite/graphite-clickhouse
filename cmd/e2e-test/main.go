package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"path"
	"runtime"
	"sort"
	"strings"
	"time"

	"go.uber.org/zap"
)

type MainConfig struct {
	Test *TestSchema `toml:"test"`
}

func IsDir(filename string) (bool, error) {
	info, err := os.Stat(filename)
	if os.IsNotExist(err) {
		return false, nil
	} else if err != nil {
		return false, err
	}

	return info.IsDir(), nil
}

func expandDir(dirname string, paths *[]string) error {
	files, err := os.ReadDir(dirname)
	if err != nil {
		return err
	}

	for _, file := range files {
		if file.IsDir() {
			if err = expandDir(path.Join(dirname, file.Name()), paths); err != nil {
				return err
			}
		} else {
			ext := path.Ext(file.Name())
			if ext == ".toml" {
				*paths = append(*paths, path.Join(dirname, file.Name()))
			}
		}
	}

	return nil
}

func expandFilename(filename string, paths *[]string) error {
	if len(filename) == 0 {
		return nil
	}

	isDir, err := IsDir(filename)
	if err == nil {
		if isDir {
			if err = expandDir(filename, paths); err != nil {
				return err
			}
		} else {
			*paths = append(*paths, filename)
		}
	}

	return err
}

// filterVersions returns the subset of all that want names; an empty want
// keeps every version. It returns an error listing the versions of want that
// are not in all.
func filterVersions(all map[string]bool, want []string) (map[string]bool, error) {
	filtered := make(map[string]bool, len(all))

	if len(want) == 0 {
		for version := range all {
			filtered[version] = all[version]
		}

		return filtered, nil
	}

	desired := make(map[string]bool, len(want))

	var unknown []string
	for _, version := range want {
		desired[version] = true

		if !all[version] {
			unknown = append(unknown, version)
		}
	}

	if len(unknown) > 0 {
		available := make([]string, 0, len(all))
		for version := range all {
			available = append(available, version)
		}
		sort.Strings(available)

		return nil, fmt.Errorf("unknown clickhouse version(s): %s (available: %s)",
			strings.Join(unknown, ", "), strings.Join(available, ", "))
	}

	for version := range all {
		if desired[version] {
			filtered[version] = all[version]
		}
	}

	return filtered, nil
}

// keepLogs keeps the per-test temp dirs and server logs instead of removing
// them, so that CI can upload them when a run fails.
var keepLogs bool

func main() {
	_, filename, _, _ := runtime.Caller(0)
	rootDir := path.Dir(path.Dir(path.Dir(filename))) // carbon-clickhouse repositiry root dir

	config := flag.String("config", "", "toml configuration file or dir where toml files is searched (recursieve)")
	verbose := flag.Bool("verbose", false, "verbose")
	breakOnError := flag.Bool("break", false, "break and wait user response if request failed")
	abortOnError := flag.Bool("abort", false, "abort tests if test failed")
	cleanup := flag.Bool("cleanup", false, "delete containers if exists before start")
	rmi := flag.Bool("rmi", false, "delete images after test end (for low space usage))")
	clickhouseFlag := flag.String("clickhouse", "", "comma separated list of clickhouse versions to run (default: all)")
	allowCchMismatch := flag.Bool("allow-cch-mismatch", false, "run even when the carbon-clickhouse image was not built from tests/carbon-clickhouse.ref (implied by $CCH_SRC)")
	flag.BoolVar(&keepLogs, "keep-logs", false, "keep the temporary dirs (logs, data) of graphite-clickhouse, carbon-clickhouse and prometheus, and copy the clickhouse-server logs to $TMPDIR, for CI artifacts")
	flag.Parse()

	logger, err := zap.NewProduction()
	if err != nil {
		log.Fatal(err)
	}

	DockerBinary = os.Getenv("DOCKER_E2E")
	if DockerBinary == "" {
		DockerBinary = "docker"
	}

	// Log which carbon-clickhouse image will be used and the fork commit it
	// was built from (tests/build-cch-image.sh stamps it as the cch-ref
	// label), so test runs are traceable to a source revision. An image that
	// cannot be inspected or was built from another commit than the pinned
	// tests/carbon-clickhouse.ref is fatal: the e2e results would not be for
	// the carbon-clickhouse version we claim to test. $CCH_SRC (a local
	// checkout) or -allow-cch-mismatch turn it into a warning.
	cch := CarbonClickhouse{}
	cchImage := cch.imageRef()

	mismatchOK := *allowCchMismatch || os.Getenv("CCH_SRC") != ""

	reportCch := logger.Fatal
	if mismatchOK {
		reportCch = logger.Warn
	}

	pinnedRef, pinErr := os.ReadFile(path.Join(rootDir, "tests", "carbon-clickhouse.ref"))
	if pinErr != nil {
		reportCch("failed to read the pinned carbon-clickhouse ref", zap.Error(pinErr))
	}

	refOut, refErr := cmdExec(DockerBinary, "image", "inspect", "--format",
		`{{index .Config.Labels "cch-ref"}}`, cchImage)

	if refErr != nil {
		reportCch("failed to inspect carbon-clickhouse image, build it with `make e2e-cch-image`",
			zap.String("image", cchImage),
			zap.Error(refErr),
		)
	} else {
		cchRef := strings.TrimSpace(refOut)

		logger.Info("carbon-clickhouse image",
			zap.String("image", cchImage),
			zap.String("cch-ref", cchRef),
		)

		if pinErr == nil && cchRef != strings.TrimSpace(string(pinnedRef)) {
			reportCch("carbon-clickhouse image does not match the pinned ref, rebuild it with `make e2e-cch-image`",
				zap.String("image", cchImage),
				zap.String("cch-ref", cchRef),
				zap.String("pinned-ref", strings.TrimSpace(string(pinnedRef))),
			)
		}
	}

	if *cleanup {
		if exist, _ := containerExist(CchContainerName); exist {
			if ok, out := containerRemove(CchContainerName); !ok {
				logger.Fatal("failed to cleanup",
					zap.String("container", CchContainerName),
					zap.String("error", out),
				)
			}
		}

		if exist, _ := containerExist(ClickhouseContainerName); exist {
			if ok, out := containerRemove(ClickhouseContainerName); !ok {
				logger.Fatal("failed to cleanup",
					zap.String("container", ClickhouseContainerName),
					zap.String("error", out),
				)
			}
		}

		if *config == "" {
			return
		}
	}

	var allConfigs []string

	err = expandFilename(*config, &allConfigs)
	if err != nil {
		logger.Fatal(
			"config",
			zap.Error(err),
		)
	}

	if len(allConfigs) == 0 {
		logger.Fatal("config should be non-null")
	}

	chVersions := make(map[string]Clickhouse)
	configs := make([]*MainConfig, 0, len(allConfigs))

	for _, config := range allConfigs {
		cfg, err := loadConfig(config, rootDir)
		if err == nil {
			configs = append(configs, cfg)

			for _, ch := range cfg.Test.Clickhouse {
				chVersions[ch.Key()] = ch
			}

			now := time.Now()
			if !initTest(cfg, rootDir, now, *verbose, *breakOnError, logger) {
				os.Exit(1)
			}
		} else {
			logger.Error("failed to read config",
				zap.String("config", config),
				zap.Error(err),
				zap.Any("decode", cfg),
			)
			// a test that cannot be loaded must not silently drop out of the run
			os.Exit(1)
		}
	}

	versions := make(map[string]bool, len(chVersions))
	for _, ch := range chVersions {
		versions[ch.Version] = true
	}

	var wantVersions []string
	for _, version := range strings.Split(*clickhouseFlag, ",") {
		if version = strings.TrimSpace(version); version != "" {
			wantVersions = append(wantVersions, version)
		}
	}

	selectedVersions, err := filterVersions(versions, wantVersions)
	if err != nil {
		logger.Error("clickhouse version filter",
			zap.String("clickhouse", *clickhouseFlag),
			zap.Error(err),
		)
		os.Exit(1)
	}

	failed := 0
	total := 0
	verifyCount := 0
	verifyFailed := 0

	_, err = cmdExec(DockerBinary, "network", "inspect", DockerNetwork)
	if err != nil {
		out, err := cmdExec(DockerBinary, "network", "create", DockerNetwork)
		if err != nil {
			logger.Error("failed to create network",
				zap.Error(err),
				zap.String("out", out),
			)
			os.Exit(1)
		}
	}

	for chVersion := range chVersions {
		ch := chVersions[chVersion]

		if !selectedVersions[ch.Version] {
			continue
		}

		if exist, out := containerExist(ClickhouseContainerName); exist {
			logger.Error("clickhouse already exist",
				zap.String("container", ClickhouseContainerName),
				zap.String("out", out),
			)
			os.Exit(1)
		}

		logger.Info("clickhouse",
			zap.Any("clickhouse image", ch.DockerImage),
			zap.Any("clickhouse version", ch.Version),
			zap.String("clickhouse config", ch.Dir),
			zap.String("tz", ch.TZ),
		)

		if clickhouseStart(&ch, logger) {
			time.Sleep(100 * time.Millisecond)

			for i := 200; i < 3000; i += 200 {
				if ch.Alive() {
					break
				}

				time.Sleep(time.Duration(i) * time.Millisecond)
			}

			if !ch.Alive() {
				logger.Error("starting clickhouse",
					zap.Any("clickhouse version", ch.Version),
					zap.String("clickhouse config", ch.Dir),
					zap.String("error", "clickhouse is down"),
				)

				failed++
				total++
				verifyCount++
				verifyFailed++
			} else {
				for _, config := range configs {
					if config.Test.chVersions[chVersion] {
						now := time.Now()
						if initTest(config, rootDir, now, *verbose, *breakOnError, logger) {
							testFailed, testTotal, vCount, vFailed := runTest(config, &ch, rootDir, now, *verbose, *breakOnError, logger)
							failed += testFailed
							total += testTotal
							verifyCount += vCount
							verifyFailed += vFailed
						} else {
							failed++
							total++
							verifyCount++
							verifyFailed++
						}
					}
				}
			}

			if !clickhouseStop(&ch, logger) {
				failed++
				verifyFailed++
			}
		} else {
			failed++
			total++
			verifyCount++
			verifyFailed++
		}

		if *rmi {
			if success, out := imageDelete(ch.DockerImage, ch.Version); !success {
				logger.Error("docker remove image",
					zap.Any("clickhouse version", ch.Version),
					zap.String("clickhouse config", ch.Dir),
					zap.String("out", out),
				)
			}
		}

		if *abortOnError && failed > 0 {
			break
		}
	}

	if failed == 0 && total == 0 {
		logger.Error("no tests were run",
			zap.String("clickhouse", *clickhouseFlag),
			zap.Int("configs", len(allConfigs)),
		)
		os.Exit(1)
	}

	if failed > 0 {
		logger.Error("tests ended",
			zap.String("status", "failed"),
			zap.Int("test_count", total),
			zap.Int("test_failed", failed),
			zap.Int("checks", verifyCount),
			zap.Int("failed", verifyFailed),
			zap.Int("configs", len(allConfigs)),
		)
		os.Exit(1)
	} else {
		logger.Info("tests ended",
			zap.String("status", "success"),
			zap.Int("test_count", total),
			zap.Int("test_failed", failed),
			zap.Int("checks", verifyCount),
			zap.Int("failed", verifyFailed),
			zap.Int("configs", len(allConfigs)),
		)
	}
}
