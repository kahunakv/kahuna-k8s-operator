# TLS

A cluster with more than one node needs TLS. The Raft port uses HTTPS, so each node needs a PKCS#12
keystore (a `.pfx` or `.p12` file that holds the certificate and its private key).

You can supply the keystore, or cert-manager can make it.

## Option 1: Supply your own keystore

1. Put the keystore in a Secret:

   ```bash
   kubectl create secret generic kahuna-tls --from-file=certificate.pfx=/path/to/certificate.pfx
   ```

2. Refer to the Secret in the cluster spec:

   ```yaml
   spec:
     tls:
       secretRef: {name: kahuna-tls}
       keystoreKey: certificate.pfx                # default
       passwordSecretRef: {name: ..., key: ...}    # omit if the keystore has no password
   ```

## Option 2: Let cert-manager make the keystore

This option needs [cert-manager](https://cert-manager.io) and an Issuer in the cluster.

```yaml
spec:
  tls:
    certManager:
      issuerRef: {name: kahuna-selfsigned, kind: Issuer}
```

The operator then does these steps:

1. It creates a `Certificate` that asks for a PKCS#12 keystore.
2. It creates a Secret with a random keystore password. It writes this Secret one time only, because
   the issued keystore contains the password.
3. It sets the server to read the `keystore.p12` key from the cert-manager Secret.

The certificate uses a wildcard name, `*.<name>-peer.<namespace>.svc.cluster.local`. Thus a scale
does not issue a new certificate or restart the nodes.

## Status

The `KeystoreReady` condition shows if the keystore exists. Without the keystore, the pods cannot
start.

## Certificate verification

`spec.tls.insecureSkipVerify` defaults to `true`. A self-signed keystore needs this value. Set it to
`false` when the CA of the issuer is in the trust store of the image.
