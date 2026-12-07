/*
Copyright 2026.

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

package controller

import (
	"archive/zip"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"

	kahunav1alpha1 "github.com/kahunakv/k8s-operator/api/v1alpha1"
)

const (
	testBucket            = "acme-kahuna-backups"
	testBundleDLL         = "/opt/gcs/Kahuna.Storage.Gcs.dll"
	testCurrentImage      = "kahunakv/kahuna:1.20.2"
	testPreGCSImage       = "kahunakv/kahuna:1.16.2"
	testGCSKeySecret      = "gcs-key"
	testGCSKeyFile        = "key.json"
	flagExtensionOption   = "--extension-option"
	flagExtensionAssembly = "--extension-assembly"
)

func gcsBackupCluster() *kahunav1alpha1.KahunaCluster {
	c := testCluster(3)
	c.Spec.Backup = &kahunav1alpha1.BackupSpec{
		Schedule: testBackupSchedule,
		GCS:      &kahunav1alpha1.BackupGCSSpec{Bucket: testBucket},
	}
	return c
}

func findVolume(vols []corev1.Volume, name string) *corev1.Volume {
	for i := range vols {
		if vols[i].Name == name {
			return &vols[i]
		}
	}
	return nil
}

func findMount(mounts []corev1.VolumeMount, name string) *corev1.VolumeMount {
	for i := range mounts {
		if mounts[i].Name == name {
			return &mounts[i]
		}
	}
	return nil
}

func TestGCSBackupFlags(t *testing.T) {
	c := gcsBackupCluster()
	c.Spec.Backup.GCS.CredentialsSecretRef = &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: testGCSKeySecret}, Key: testGCSKeyFile,
	}
	c.Spec.Backup.GCS.Options = map[string]string{
		"gcs.require-public-access-prevention": strconv.FormatBool(false),
		"gcs.deletion-policy-reaction":         "fail",
	}

	args := staticArgs(c)
	for flag, want := range map[string][]string{
		"--pitr-backup-dir":         {localBackupDir},
		"--pitr-backup-target":      {"gcs"},
		"--pitr-backup-scratch-dir": {backupScratchDir},
		"--pitr-backup-cluster-id":  {"kv/kahuna"},
		"--backup-gc-interval":      {"0"},
		flagExtensionAssembly:       {gcsBundleDir + "/Kahuna.Storage.Gcs.dll"},
		// The typed fields first, then the options by key: the order is part of the pod template.
		flagExtensionOption: {
			"gcs.bucket=" + testBucket,
			"gcs.prefix=kv/kahuna/",
			"gcs.credentials-path=" + gcsCredentialsPath,
			"gcs.deletion-policy-reaction=fail",
			"gcs.require-public-access-prevention=false",
		},
	} {
		if got := argValues(args, flag); !slices.Equal(got, want) {
			t.Errorf("%s = %v, want %v", flag, got, want)
		}
	}
	if strings.Contains(strings.Join(args, " "), backupMountPath+"/") {
		t.Errorf("a bucket cluster points at the shared backup mount:\n%v", args)
	}
	// The values survive the shell quoting of the generated script.
	if got := argValues(runEntrypoint(t, c, 3, "kahuna-0", false), flagExtensionOption); !slices.Equal(got, argValues(args, flagExtensionOption)) {
		t.Errorf("the script passes %s %v", flagExtensionOption, got)
	}
}

func TestGCSPrefixCanBeTheBucketRoot(t *testing.T) {
	c := gcsBackupCluster()
	c.Spec.Backup.GCS.Prefix = ptr.To("")
	if got := gcsExtensionOptions(c); !slices.Contains(got, "gcs.prefix=") {
		t.Errorf("an empty prefix was replaced: %v", got)
	}
}

func TestGCSBackupPodNeedsNoSharedVolume(t *testing.T) {
	c := gcsBackupCluster()
	c.Spec.Backup.GCS.CredentialsSecretRef = &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: testGCSKeySecret}, Key: testGCSKeyFile,
	}
	c.Spec.Resources = corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")}}
	c.Spec.SecurityContext = &corev1.SecurityContext{RunAsUser: ptr.To(int64(1654))}

	vols, mounts := podVolumes(c), podVolumeMounts(c)
	if v := findVolume(vols, backupVolumeName); v != nil {
		t.Errorf("a bucket cluster mounts a backup claim: %+v", v)
	}
	if findVolume(vols, backupMACVolumeName) == nil || findMount(mounts, backupMACVolumeName) == nil {
		t.Error("the MAC key is not mounted")
	}
	if v := findVolume(vols, extensionVolumeName); v == nil || v.EmptyDir == nil {
		t.Errorf("extension volume: %+v", v)
	}
	if m := findMount(mounts, extensionVolumeName); m == nil || m.MountPath != extensionMountPath || !m.ReadOnly {
		t.Errorf("extension mount: %+v", m)
	}
	if v := findVolume(vols, gcsCredentialsVolName); v == nil || v.Secret.SecretName != testGCSKeySecret ||
		v.Secret.Items[0].Key != testGCSKeyFile || v.Secret.Items[0].Path != gcsCredentialsFileName {
		t.Errorf("credentials volume: %+v", v)
	}

	sts := desiredStatefulSet(c, 0)
	inits := sts.Spec.Template.Spec.InitContainers
	if len(inits) != 1 || inits[0].Name != fetchExtensionContainerName {
		t.Fatalf("init containers: %+v", inits)
	}
	fetch := inits[0]
	env := map[string]string{}
	for _, e := range fetch.Env {
		env[e.Name] = e.Value
	}
	if env["PACKAGE_URL"] != "https://api.nuget.org/v3-flatcontainer/kahuna.storage.gcs/1.16.3/kahuna.storage.gcs.1.16.3.nupkg" ||
		env["PACKAGE_SHA256"] != defaultGCSPackageSHA256 || env["BUNDLE_DIR"] != gcsBundleDir ||
		env["CACHE_DIR"] != extensionCacheDir {
		t.Errorf("fetch env: %v", env)
	}
	if fetch.Image != defaultExtensionFetchImage {
		t.Errorf("fetch image %q", fetch.Image)
	}
	// The cache lives on the data volume, so the fetch must mount it, as the same user as the server.
	if m := findMount(fetch.VolumeMounts, dataVolumeName); m == nil || m.MountPath != storageMountPath {
		t.Errorf("fetch mounts: %+v", fetch.VolumeMounts)
	}
	if fetch.SecurityContext != c.Spec.SecurityContext || !fetch.Resources.Limits.Memory().Equal(resource.MustParse("2Gi")) {
		t.Errorf("fetch runs with security context %+v and resources %+v", fetch.SecurityContext, fetch.Resources)
	}
}

func TestGCSBundleInTheImageSkipsTheFetch(t *testing.T) {
	c := gcsBackupCluster()
	c.Spec.Backup.GCS.Extension = &kahunav1alpha1.BackupExtensionSpec{AssemblyPath: testBundleDLL}

	if inits := desiredStatefulSet(c, 0).Spec.Template.Spec.InitContainers; len(inits) != 0 {
		t.Errorf("init containers: %+v", inits)
	}
	if findVolume(podVolumes(c), extensionVolumeName) != nil || findMount(podVolumeMounts(c), extensionVolumeName) != nil {
		t.Error("an image with the bundle still gets the extension volume")
	}
	if got := argValues(staticArgs(c), flagExtensionAssembly); !slices.Equal(got, []string{testBundleDLL}) {
		t.Errorf("%s = %v", flagExtensionAssembly, got)
	}
}

func TestPackageURL(t *testing.T) {
	p := &kahunav1alpha1.ExtensionPackageSpec{Version: "1.17.0-RC.1", SHA256: defaultGCSPackageSHA256}
	if got := packageURL(p); got != "https://api.nuget.org/v3-flatcontainer/kahuna.storage.gcs/1.17.0-rc.1/kahuna.storage.gcs.1.17.0-rc.1.nupkg" {
		t.Errorf("default URL %q", got)
	}
	p.URL = "https://mirror.example/gcs.nupkg"
	if got := packageURL(p); got != p.URL {
		t.Errorf("mirror URL %q", got)
	}
}

// A cluster that also loads an extension through extraArgs, a storage engine for example, must keep
// its backup target: the server refuses a repeated option, and replacing the operator's flag would
// drop the gcs target.
func TestExtraArgsAddToTheGeneratedExtensionFlags(t *testing.T) {
	c := gcsBackupCluster()
	c.Spec.ExtraArgs = []string{
		"--extension-assembly=/opt/solarium/Solarium.dll", flagMaxSessions, "5",
		flagExtensionOption, "solarium.environment=io_uring", "solarium.threads=4",
	}
	args := staticArgs(c)
	if n := countFlag(args, flagExtensionAssembly) + countFlag(args, "--extension-assembly=/opt/solarium/Solarium.dll"); n != 1 {
		t.Fatalf("%s appears %d times:\n%v", flagExtensionAssembly, n, args)
	}
	if countFlag(args, flagExtensionOption) != 1 {
		t.Fatalf("%s appears more than once:\n%v", flagExtensionOption, args)
	}
	if got := argValues(args, flagExtensionAssembly); !slices.Equal(got, []string{gcsBundleDir + "/" + gcsAssemblyName, "/opt/solarium/Solarium.dll"}) {
		t.Errorf("%s = %v", flagExtensionAssembly, got)
	}
	got := argValues(args, flagExtensionOption)
	if !slices.Contains(got, "gcs.bucket="+testBucket) || !slices.Contains(got, "solarium.environment=io_uring") ||
		!slices.Contains(got, "solarium.threads=4") {
		t.Errorf("%s = %v", flagExtensionOption, got)
	}
	if v := argValues(args, flagMaxSessions); !slices.Equal(v, []string{"5"}) {
		t.Errorf("the other extraArgs were lost: %v", args)
	}
}

// Without a bucket the operator sets no extension flag, and extraArgs keep their exact text and
// order: a reordering would change the pod template and roll the cluster on an operator upgrade.
func TestExtraArgsExtensionFlagsStayAsWrittenWithoutGCS(t *testing.T) {
	c := testCluster(3)
	c.Spec.ExtraArgs = []string{"--extension-assembly=/opt/solarium/Solarium.dll", flagMaxSessions, "5"}
	args := staticArgs(c)
	if tail := args[len(args)-3:]; !slices.Equal(tail, c.Spec.ExtraArgs) {
		t.Errorf("extraArgs changed: %v", tail)
	}
}

func TestBackupUnsupportedForGCSBeforeExtensionTargets(t *testing.T) {
	c := gcsBackupCluster()
	for image, unsupported := range map[string]bool{
		testPreGCSImage:          true,
		"kahunakv/kahuna:1.15.6": true,
		"kahunakv/kahuna:1.16.3": false,
		testCurrentImage:         false,
		testLatestImage:          false,
	} {
		c.Spec.Image = image
		if got := backupUnsupported(c) != ""; got != unsupported {
			t.Errorf("%s: unsupported = %v, want %v (%q)", image, got, unsupported, backupUnsupported(c))
		}
	}
}

// writeTestPackage builds a package with a bundle under tools/kahuna-extension/ and a lib/ copy that
// must not be unpacked, and returns its path and digest.
func writeTestPackage(t *testing.T, dir string) (string, string) {
	t.Helper()
	path := filepath.Join(dir, "gcs.nupkg")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := zip.NewWriter(f)
	for name, body := range map[string]string{
		"tools/kahuna-extension/Kahuna.Storage.Gcs.dll":       "bundle dll",
		"tools/kahuna-extension/Kahuna.Storage.Gcs.deps.json": "{}",
		"tools/kahuna-extension/runtimes/win/lib/x.dll":       "nested",
		"lib/net10.0/Kahuna.Storage.Gcs.dll":                  "lib dll",
	} {
		fw, err := w.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fw.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	return path, hex.EncodeToString(sum[:])
}

// The fetch script runs against a wget stub that serves a local package and counts its calls. This
// tests the script's own logic: the digest check, the cache on the data volume, and the unpack.
func TestFetchExtensionScript(t *testing.T) {
	for _, tool := range []string{"sh", "unzip", "sha256sum"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is not installed", tool)
		}
	}
	dir := t.TempDir()
	pkg, digest := writeTestPackage(t, dir)

	bin := filepath.Join(dir, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	calls := filepath.Join(dir, "wget-calls")
	stub := `#!/bin/sh
echo "$@" >> "$WGET_CALLS"
[ -z "${WGET_FAIL:-}" ] || exit 4
while [ $# -gt 0 ]; do
  case "$1" in -O) out="$2"; shift 2 ;; *) shift ;; esac
done
cp "$WGET_SERVES" "$out"
`
	if err := os.WriteFile(filepath.Join(bin, "wget"), []byte(stub), 0o755); err != nil {
		t.Fatal(err)
	}

	cache := filepath.Join(dir, "storage", "extensions")
	bundle := filepath.Join(dir, "ext", "gcs")
	run := func(sha string, extraEnv ...string) (string, error) {
		cmd := exec.Command("sh", "-c", fetchExtensionScript)
		cmd.Env = append(os.Environ(),
			"PATH="+bin+":"+os.Getenv("PATH"),
			"PACKAGE_URL=https://example.test/gcs.nupkg",
			"PACKAGE_SHA256="+sha,
			"CACHE_DIR="+cache,
			"BUNDLE_DIR="+bundle,
			"WGET_CALLS="+calls,
			"WGET_SERVES="+pkg,
		)
		cmd.Env = append(cmd.Env, extraEnv...)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	wgetCalls := func() int {
		raw, err := os.ReadFile(calls)
		if os.IsNotExist(err) {
			return 0
		}
		if err != nil {
			t.Fatal(err)
		}
		return strings.Count(string(raw), "\n")
	}

	// A package with another digest is refused, and nothing is cached or unpacked.
	wrong := strings.Repeat("0", 64)
	if out, err := run(wrong); err == nil || !strings.Contains(out, "not the "+wrong) {
		t.Fatalf("a package with the wrong digest was accepted: %v\n%s", err, out)
	}
	if entries, _ := os.ReadDir(cache); len(entries) != 0 {
		t.Errorf("the refused package was kept: %v", entries)
	}
	if _, err := os.Stat(bundle); !os.IsNotExist(err) {
		t.Errorf("a refused package was unpacked: %v", err)
	}

	// The first start downloads and unpacks only the bundle.
	if out, err := run(digest); err != nil {
		t.Fatalf("fetch failed: %v\n%s", err, out)
	}
	if got, err := os.ReadFile(filepath.Join(bundle, "Kahuna.Storage.Gcs.dll")); err != nil || string(got) != "bundle dll" {
		t.Fatalf("bundle DLL: %q, %v", got, err)
	}
	if _, err := os.Stat(filepath.Join(bundle, "runtimes", "win", "lib", "x.dll")); err != nil {
		t.Errorf("the bundle lost its layout: %v", err)
	}
	if _, err := os.Stat(filepath.Join(bundle, "lib")); !os.IsNotExist(err) {
		t.Errorf("the lib/ copy was unpacked: %v", err)
	}
	if n := wgetCalls(); n != 2 {
		t.Errorf("wget ran %d times, want 2 (the refused and the accepted download)", n)
	}

	// A restart uses the cached package, even while the package source is down.
	if out, err := run(digest, "WGET_FAIL=1"); err != nil {
		t.Fatalf("a restart needed the package source: %v\n%s", err, out)
	}
	if n := wgetCalls(); n != 2 {
		t.Errorf("a restart downloaded again: %d calls", n)
	}

	// A damaged copy is downloaded again rather than loaded.
	cached := filepath.Join(cache, digest+".nupkg")
	if err := os.WriteFile(cached, []byte("damaged"), 0o644); err != nil {
		t.Fatal(err)
	}
	if out, err := run(digest); err != nil {
		t.Fatalf("fetch after damage failed: %v\n%s", err, out)
	}
	if n := wgetCalls(); n != 3 {
		t.Errorf("a damaged copy was not downloaded again: %d calls", n)
	}

	// A new version replaces the cached package of the old one.
	stale := filepath.Join(cache, wrong+".nupkg")
	if err := os.WriteFile(stale, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if out, err := run(digest); err != nil {
		t.Fatalf("fetch failed: %v\n%s", err, out)
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Errorf("the package of an earlier version was kept: %v", err)
	}
}

// A new package changes nothing in the server's command line, but a node that still runs the old one
// has not rolled yet, so the backup gate must see the change.
func TestExtensionPackageIsPartOfTheConfigHash(t *testing.T) {
	c := gcsBackupCluster()
	before := configHash(entrypointScript(c))
	c.Spec.Backup.GCS.Extension = &kahunav1alpha1.BackupExtensionSpec{Package: &kahunav1alpha1.ExtensionPackageSpec{
		Version: "1.17.0", SHA256: strings.Repeat("a", 64),
	}}
	if configHash(entrypointScript(c)) == before {
		t.Error("a new extension package left the config hash unchanged")
	}
}
