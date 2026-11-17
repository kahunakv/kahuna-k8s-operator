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
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	kahunav1alpha1 "github.com/kahunakv/k8s-operator/api/v1alpha1"
)

const (
	// gcsBackupTarget is the name the Kahuna.Storage.Gcs extension registers its backup target under.
	gcsBackupTarget = "gcs"

	// defaultGCSPackageVersion and defaultGCSPackageSHA256 are the package the CRD defaults
	// spec.backup.gcs.extension to. They apply here only to an object stored without that default.
	defaultGCSPackageVersion = "1.16.3"
	defaultGCSPackageSHA256  = "f1a5d83977ffa6f71f2f6efb6dea4ec43bc17423fd1743888119f17c51388973"
	// defaultExtensionFetchImage runs the download when the spec names no image. It must match the
	// CRD default of spec.backup.gcs.extension.package.image.
	defaultExtensionFetchImage = "alpine:3.24.4"

	// gcsPackageID is the NuGet id of the extension, lowercased as the flat container wants it.
	gcsPackageID = "kahuna.storage.gcs"
	// nugetFlatContainer is the nuget.org package content endpoint.
	nugetFlatContainer = "https://api.nuget.org/v3-flatcontainer"
)

// gcsBackupVersion is the first Kahuna release that loads a backup target from an extension assembly
// and that the published Kahuna.Storage.Gcs package accepts: the package is built against
// Kahuna.Core 1.16.3, and a server refuses a package built against a newer core than its own. It is
// also the first release that exits non-zero when the backup storage cannot start, which is what
// turns a bucket that fails its checks into a pod that is not ready.
var gcsBackupVersion = [3]int{1, 16, 3}

// gcsExtension resolves where the nodes get the Kahuna.Storage.Gcs bundle. The CRD defaults the
// field, so the fallback is only for an object stored before the field had a default.
func gcsExtension(g *kahunav1alpha1.BackupGCSSpec) kahunav1alpha1.BackupExtensionSpec {
	if g.Extension != nil && (g.Extension.Package != nil || g.Extension.AssemblyPath != "") {
		return *g.Extension
	}
	return kahunav1alpha1.BackupExtensionSpec{Package: &kahunav1alpha1.ExtensionPackageSpec{
		Version: defaultGCSPackageVersion,
		SHA256:  defaultGCSPackageSHA256,
	}}
}

// gcsPackage returns the package to fetch, or nil when the image carries the bundle.
func gcsPackage(cluster *kahunav1alpha1.KahunaCluster) *kahunav1alpha1.ExtensionPackageSpec {
	g := backupGCS(cluster)
	if g == nil {
		return nil
	}
	return gcsExtension(g).Package
}

// gcsAssemblyPath is the extension DLL the server loads with --extension-assembly.
func gcsAssemblyPath(cluster *kahunav1alpha1.KahunaCluster) string {
	if p := gcsExtension(backupGCS(cluster)).AssemblyPath; p != "" {
		return p
	}
	return gcsBundleDir + "/" + gcsAssemblyName
}

// packageURL is where the package is downloaded from.
func packageURL(p *kahunav1alpha1.ExtensionPackageSpec) string {
	if p.URL != "" {
		return p.URL
	}
	v := strings.ToLower(p.Version)
	return fmt.Sprintf("%s/%s/%s/%s.%s.nupkg", nugetFlatContainer, gcsPackageID, v, gcsPackageID, v)
}

// gcsExtensionOptions renders the --extension-option values of the gcs target. The typed fields come
// first, then the free-form options sorted by key: the command line is part of the pod template hash,
// so its order must not depend on map iteration.
func gcsExtensionOptions(cluster *kahunav1alpha1.KahunaCluster) []string {
	g := backupGCS(cluster)
	opts := []string{
		"gcs.bucket=" + g.Bucket,
		"gcs.prefix=" + gcsPrefix(cluster),
	}
	if g.CredentialsSecretRef != nil {
		opts = append(opts, "gcs.credentials-path="+gcsCredentialsPath)
	}
	for _, k := range slices.Sorted(maps.Keys(g.Options)) {
		opts = append(opts, k+"="+g.Options[k])
	}
	return opts
}

// fetchExtensionScript downloads the package once per node, checks its digest, and unpacks the
// bundle for the server. It reads everything that varies from the environment, so the script itself
// is the same for every cluster. It is plain POSIX sh, for busybox and for the tests.
//
// The package is kept on the data volume, named by its digest, and checked again on every start: a
// node that restarts while the package source is down still starts, and a copy that was damaged on
// disk is downloaded again instead of being loaded.
const fetchExtensionScript = `set -eu
digest() { sha256sum "$1" | cut -d ' ' -f 1; }
pkg="$CACHE_DIR/$PACKAGE_SHA256.nupkg"
mkdir -p "$CACHE_DIR"
if [ -f "$pkg" ] && [ "$(digest "$pkg")" = "$PACKAGE_SHA256" ]; then
  echo "kahuna-operator: using the cached package $pkg"
else
  echo "kahuna-operator: downloading $PACKAGE_URL"
  rm -f "$pkg.part"
  wget -q -T 60 -O "$pkg.part" "$PACKAGE_URL"
  got="$(digest "$pkg.part")"
  if [ "$got" != "$PACKAGE_SHA256" ]; then
    rm -f "$pkg.part"
    echo "kahuna-operator: $PACKAGE_URL has SHA-256 $got, not the $PACKAGE_SHA256 that the KahunaCluster names" >&2
    exit 1
  fi
  mv "$pkg.part" "$pkg"
fi
for old in "$CACHE_DIR"/*.nupkg; do
  if [ "$old" != "$pkg" ]; then rm -f "$old"; fi
done
rm -rf "$BUNDLE_DIR" "$BUNDLE_DIR.unpack"
mkdir -p "$BUNDLE_DIR.unpack"
unzip -q "$pkg" 'tools/kahuna-extension/*' -d "$BUNDLE_DIR.unpack"
mv "$BUNDLE_DIR.unpack/tools/kahuna-extension" "$BUNDLE_DIR"
rm -rf "$BUNDLE_DIR.unpack"
echo "kahuna-operator: unpacked the extension bundle into $BUNDLE_DIR"
`

// fetchExtensionContainer builds the init container that puts the bundle in place, or returns nil
// when the image carries the bundle itself.
//
// It runs with the Kahuna container's security context, so the cached package on the data volume
// has the same owner as the store, and with its resources, so it does not raise the pod's request.
func fetchExtensionContainer(cluster *kahunav1alpha1.KahunaCluster) *corev1.Container {
	p := gcsPackage(cluster)
	if p == nil {
		return nil
	}
	image := p.Image
	if image == "" {
		image = defaultExtensionFetchImage
	}
	return &corev1.Container{
		Name:    fetchExtensionContainerName,
		Image:   image,
		Command: []string{"/bin/sh", "-c", fetchExtensionScript},
		Env: []corev1.EnvVar{
			{Name: "PACKAGE_URL", Value: packageURL(p)},
			{Name: "PACKAGE_SHA256", Value: p.SHA256},
			{Name: "CACHE_DIR", Value: extensionCacheDir},
			{Name: "BUNDLE_DIR", Value: gcsBundleDir},
		},
		Resources:       cluster.Spec.Resources,
		SecurityContext: cluster.Spec.SecurityContext,
		VolumeMounts: []corev1.VolumeMount{
			{Name: dataVolumeName, MountPath: storageMountPath},
			{Name: extensionVolumeName, MountPath: extensionMountPath},
		},
	}
}

// takeListFlag removes every occurrence of flag from args, in the "--flag v1 v2" and "--flag=v1 v2"
// spellings, and returns the remaining arguments and the values the flag carried.
func takeListFlag(args []string, flag string) (rest, values []string) {
	taking := false
	for _, a := range args {
		if name, ok := flagName(a); ok {
			taking = name == flag
			if taking {
				if _, v, hasValue := strings.Cut(a, "="); hasValue {
					values = append(values, v)
				}
				continue
			}
		}
		if taking {
			values = append(values, a)
			continue
		}
		rest = append(rest, a)
	}
	return rest, values
}
