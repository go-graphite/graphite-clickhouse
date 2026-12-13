package main

import (
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"text/template"
)

const CchDefaultImage = "localhost/carbon-clickhouse:e2e"

var CchContainerName = "carbon-clickhouse-gch-test"

type CarbonClickhouse struct {
	Version string `toml:"version"`

	DockerImage string `toml:"image"`

	Template string `toml:"template"` // carbon-clickhouse config template

	TZ string `toml:"tz"` // override timezone

	address   string `toml:"-"`
	container string `toml:"-"`
	storeDir  string `toml:"-"`

	// promAddress publishes the carbon-clickhouse Prometheus remote_write
	// receiver ([prometheus] listen, ":2006" in the e2e templates) on the host
	promAddress string `toml:"-"`
}

func (c *CarbonClickhouse) Start(testDir, clickhouseURL string) (string, error) {
	if len(c.Version) == 0 {
		c.Version = "latest"
	}

	var err error

	c.container = CchContainerName

	c.storeDir, err = os.MkdirTemp("", "carbon-clickhouse")
	if err != nil {
		return "", err
	}

	c.address, err = getFreeTCPPort("")
	if err != nil {
		c.Cleanup()
		return "", err
	}

	c.promAddress, err = getFreeTCPPort("")
	if err != nil {
		c.Cleanup()
		return "", err
	}

	name := filepath.Base(c.Template)
	tpl := path.Join(testDir, c.Template)

	tmpl, err := template.New(name).ParseFiles(tpl)
	if err != nil {
		c.Cleanup()
		return "", err
	}

	param := struct {
		CLICKHOUSE_URL string
		CCH_ADDR       string
	}{
		CLICKHOUSE_URL: clickhouseURL,
		CCH_ADDR:       c.address,
	}

	configFile := path.Join(c.storeDir, "carbon-clickhouse.conf")

	f, err := os.OpenFile(configFile, os.O_WRONLY|os.O_CREATE, 0644)
	if err != nil {
		c.Cleanup()
		return "", err
	}

	err = tmpl.ExecuteTemplate(f, name, param)
	if err != nil {
		f.Close()
		c.Cleanup()

		return "", err
	}

	if err = f.Close(); err != nil {
		c.Cleanup()
		return "", err
	}

	tz := os.Getenv("TZ")

	_, tzErr := os.Stat("/etc/timezone")
	haveTimezoneFile := tzErr == nil

	cchStart := c.runArgs(DockerBinary, os.Getuid(), os.Getgid(), tz, haveTimezoneFile)

	cmd := exec.Command(DockerBinary, cchStart...)

	out, err := cmd.CombinedOutput()
	if err == nil {
		dateLocal, _ := exec.Command("date").Output()
		dateLocalStr := strings.TrimRight(string(dateLocal), "\n")
		_, dateOnCCH := containerExec(c.container, []string{"date"})
		fmt.Printf("date local %s, on carbon-clickhouse %s\n", dateLocalStr, dateOnCCH)
	}

	return string(out), err
}

// imageRef returns the container image to run: the configured image, $CCH_IMAGE
// or CchDefaultImage, in that order. The version tag is appended only when the
// image reference does not already contain a tag (`:` after the last `/`).
func (c *CarbonClickhouse) imageRef() string {
	image := c.DockerImage
	if image == "" {
		image = os.Getenv("CCH_IMAGE")
	}
	if image == "" {
		image = CchDefaultImage
	}

	if i := strings.LastIndexByte(image, '/'); i < 0 || !strings.Contains(image[i+1:], ":") {
		return image + ":" + c.Version
	}

	return image
}

// runArgs returns everything after the docker binary for `docker run`.
// uid, gid, tz and haveTimezoneFile are passed in so the function stays pure;
// Start computes them.
func (c *CarbonClickhouse) runArgs(docker string, uid, gid int, tz string, haveTimezoneFile bool) []string {
	cchStart := []string{"run", "-d",
		"--name", c.container,
		"--label", "graphite-ch-e2e=1",
		"-p", c.address + ":2003",
		// Prometheus remote_write receiver ([prometheus] listen = ":2006")
		"-p", c.promAddress + ":2006",
		"-v", c.storeDir + ":/etc/carbon-clickhouse",
	}

	if filepath.Base(docker) == "podman" {
		// rootless podman with --userns=keep-id maps the invoking user's uid/gid
		// into the container 1:1. Run as that user: the image's built-in user
		// ("carbon", uid 100) is not mapped and cannot write the host-owned
		// mounted store dir (logs, data).
		cchStart = append(cchStart, "--userns=keep-id", "--user", fmt.Sprintf("%d:%d", uid, gid))
	} else {
		cchStart = append(cchStart, "--user", fmt.Sprintf("%d:%d", uid, gid))
	}

	if haveTimezoneFile {
		cchStart = append(cchStart, "-v", "/etc/timezone:/etc/timezone:ro")
	}

	cchStart = append(cchStart,
		// TZ, need to be same as graphite-clickhouse for prevent bugs, ike issue #184
		"-v", "/etc/localtime:/etc/localtime:ro",
		"--network", DockerNetwork,
	)

	// an empty TZ means UTC in the container, not the host zone from /etc/localtime
	if tz != "" {
		cchStart = append(cchStart, "-e", "TZ="+tz)
	}

	cchStart = append(cchStart, c.imageRef())

	return cchStart
}

func (c *CarbonClickhouse) Stop(delete bool) (string, error) {
	if len(c.container) == 0 {
		return "", nil
	}

	chStop := []string{"stop", c.container}

	cmd := exec.Command(DockerBinary, chStop...)
	out, err := cmd.CombinedOutput()

	if err == nil && delete {
		return c.Delete()
	}

	return string(out), err
}

func (c *CarbonClickhouse) Delete() (string, error) {
	if len(c.container) == 0 {
		return "", nil
	}

	chDel := []string{"rm", c.container}

	cmd := exec.Command(DockerBinary, chDel...)
	out, err := cmd.CombinedOutput()

	if err == nil {
		c.container = ""
	}

	c.Cleanup()

	return string(out), err
}

func (c *CarbonClickhouse) Cleanup() {
	if c.storeDir != "" {
		if !keepLogs {
			os.RemoveAll(c.storeDir)
		}

		c.storeDir = ""
	}
}

func (c *CarbonClickhouse) Address() string {
	return c.address
}

// PromAddress returns the host address of the carbon-clickhouse Prometheus
// remote_write receiver, without the scheme.
func (c *CarbonClickhouse) PromAddress() string {
	return c.promAddress
}

func (c *CarbonClickhouse) Container() string {
	return c.container
}
