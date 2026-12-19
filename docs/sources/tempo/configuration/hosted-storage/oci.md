---
title: OCI Object Storage permissions and management
menuTitle: OCI Object Storage
description: OCI Object Storage permissions and configuration options for Tempo.
---

# OCI Object Storage permissions and management

Tempo supports Oracle Cloud Infrastructure (OCI) Object Storage for both monolithic and distributed modes.
Tempo talks to the Object Storage API with the OCI SDK, so no S3 compatibility layer or long-lived credential is needed.

Tempo supports the following ways of signing requests, selected with `provider`:

- `resource-principal` (default): the workload's resource principal, for example the RPST (version 2.2) that a sidecar writes for a Kubernetes pod.
  The `OCI_RESOURCE_PRINCIPAL_VERSION`, `OCI_RESOURCE_PRINCIPAL_RPST` and `OCI_RESOURCE_PRINCIPAL_PRIVATE_PEM` environment variables must be set, and `OCI_RESOURCE_PRINCIPAL_REGION` unless `region` is set.
  The token files are read again as they are replaced.
- `instance-principal`: the instance principal of the host.
- `config-file`: the user in the standard OCI configuration file or environment.

## Configuration

```yaml
storage:
  trace:
    backend: oci
    oci:
      bucket: tempo
      region: us-sanjose-1
      namespace: mytenancynamespace
```

| Option      | Description                                                                                                                                         |
| ----------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `bucket`    | The bucket that holds the blocks. Required.                                                                                                         |
| `region`    | The region of the bucket. For the resource principal it overrides `OCI_RESOURCE_PRINCIPAL_REGION`.                                                  |
| `namespace` | The Object Storage namespace. When empty it is looked up, which needs a `GetNamespace` grant that a policy scoped to one bucket does not include.   |
| `provider`  | `resource-principal` (default), `instance-principal` or `config-file`.                                                                              |
| `prefix`    | A prefix for every object name, to share a bucket.                                                                                                  |
| `part_size` | The size in bytes of the parts of a multipart upload. Defaults to 16 MiB. OCI needs at least 10 MiB for every part but the last.                   |

## Permissions

Tempo needs to list, read, write and delete objects in the bucket. Listing the bucket at start-up needs only the object inspect permission, so a policy such as the following is enough:

```
Allow dynamic-group tempo to manage objects in compartment mycompartment where target.bucket.name = 'tempo'
```

Large blocks are written as multipart uploads. Add a lifecycle rule that aborts incomplete multipart uploads, so an upload that was interrupted does not leave parts behind.

## Metrics

Every request to Object Storage is recorded in `tempodb_backend_request_duration_seconds`, labelled by HTTP `operation` (method) and `status_code`, the same series the S3, GCS and Azure backends publish. A rising count of `401` or `403` means the token or the policy is wrong. A `404` is normal: Tempo probes for objects that may not exist.

## Limitations

- Hedged requests are not supported.
- The user-configurable overrides API cannot use the `oci` backend yet.
