# secretfields

`secretfields` checks a connector config schema (`config_schema.json`) for
fields that hold a credential but are not marked secret. When a field is not
secret, C1 stores its value as plain text and shows it unmasked.

The module is used by:

- `secret-field-lint`, the `verify / secret-fields` check in connector CI.
- The weekly fleet scan in baton-admin.

The module is separate from the main baton-sdk module and has no
dependencies, so CI can run it without a token:

```sh
go run github.com/conductorone/baton-sdk/secretfields/cmd/secret-field-lint@v0.1.0 \
  --schema config_schema.json --mode warn
```

## The rule

### Name test

1. Split the field name into segments on `_`, `-`, `.`, space, and camelCase
   boundaries, in lowercase. An uppercase run stays one segment
   (`APIKEY` is `apikey`; `APIKey` is `api`, `key`).
2. If the last segment is one of `url uri endpoint id type method name kind
   mode path file prefix subject issuer audience`, the name does not count.
   These names point at a credential instead of holding one (`token-url`,
   `api-key-id`).
3. The name counts if a segment is one of `password passwd secret secrets
   token apikey passphrase credential credentials pat jwt dsn`, or if
   `connection` is followed by `string` (`connection-string`,
   `connectionString`).
4. `key` counts only together with `api`, `private`, `access`, `signing`, or
   `session` (`api-key`, `private-key`). `key` alone, `sort-key`, and
   `public-key` do not count.

Accepted gaps:

- A credential whose name ends in an exempt segment does not count, for
  example `access-token-url` that holds a token.
- Plural forms that are not in the list do not count, for example
  `api-tokens` or `db-passwords`.

The field description is never read.

### Type rules

| Field type | Rule | Finding |
|---|---|---|
| Any field with `isOps` | Skipped. C1 does not show ops fields in the connector form. | — |
| String (plain, `MULTILINE`, `RANDOM`, `CONNECTOR_DERIVED_OPTIONS`) | Name test. A match that is not secret is a finding. | `UnmarkedCredential` |
| String `FILE_UPLOAD` | Must be secret. The name test and its exemptions do not apply. | `UnmarkedFileUpload` |
| String `OAUTH2` | Skipped. C1 seals OAuth2 values by type. | — |
| String map | Name test. | `UnmarkedCredential` |
| String slice | Must not be secret: C1 stores slices as plain text. A credential-like name is also a finding. | `SecretSlice`, `CredentialSlice` |
| Bool, int, resource, entitlement, grant | Skipped. | — |

A string field type that this lint version does not know (for example, a
type from a newer SDK) is checked as a plain string field, and the lint
shows a warning.

### Released versions

With `--registry` and `--connector`, the lint also reads the released config
schemas of the connector from the public C1 connector registry
(`https://dist.conductorone.com/api/v1`, no token). It reads the versions that
the `stable`, `preview` and `latest` channels point at, from
`/connectors/{org}/{name}` and `/connectors/{org}/{name}/versions/{version}`.
The registry lists every released connector, not only the ones that C1 runs
as lambdas. The lint compares:

- A field that is secret in a release and plain text in the PR fails
  (`SecretRemoved`).
- A field that is plain text in a release and secret in the PR gives a
  warning (`BecameSecret`). It never fails. Tenants who saved a plain-text
  value fail at sync until support enters the value again with the support
  dashboard tool. Plan that step before the release, or keep the field plain
  text with a temporary allowlist entry until the step is ready.
- A field that no release has follows the normal rule.
- A field is compared only when the secret flag has an effect on its type
  in the release and in the PR: string (except `OAUTH2`), `FILE_UPLOAD` and
  string map. String slices, `OAUTH2`, bool and int fields are not compared,
  because C1 ignores the flag on them.

The lint names the versions that it compared. It tries a registry request
up to 3 times after a rate limit (HTTP 429), a server error or a network
error, and follows `Retry-After` up to 5 seconds. If the registry still
cannot be read, or if none of the channel versions has a
config schema in the registry, the lint shows a warning, skips only this
comparison, and runs the other rules. A released version whose config schema
the lint cannot read gets its
own warning, and the lint compares with the other versions.

A connector that has no release gets a notice, and the normal rules apply.
The lint treats a 404 as "no release" only when the body is the registry's
not-found status (`{"code":5,...}`). Any other 404, for example from a wrong
`--registry` path, is an error and gives a warning.

## How to fix a finding

Go connector:

```go
field.StringField("client-secret", field.WithIsSecret(true))
```

Axiomatic connector (`config.yaml`):

```yaml
- name: client-secret
  secret: true
```

baton-axiomatic refuses a secret field with a `default`, and a secret field
with `sdk_field: ticketing`. The axiomatic runtime does not give secret
fields to the connector code.

## Allowlist

If a field matches the name test but is not a credential, add an entry to
`secret-field-allowlist.yaml` in baton-admin. Connector Engine must approve
the PR. baton-admin writes the entries of each connector into its verify
workflow.

```yaml
entries:
  - connector: baton-example
    field: customer-api-key
    type: string
    reason: Tenant identifier sent as a request header; not a credential.
```

- `field`, `type` and `reason` are required. An entry can have only the
  keys `field`, `type`, `reason`, `temporary` and `expires`. An unknown key
  is an error, and the lint exits 2.
- `type` is the field type when the entry was approved: `string`,
  `string:multiline`, `string:random`, `string:connector_derived_options`,
  or `string_map`. Any other value is an error. If the field type changes,
  the entry no longer applies, and the lint checks the field again on each
  run until the entry is updated.
- An entry covers only `UnmarkedCredential`. It never covers a file upload,
  a slice, or a field that was secret in a release.
- `temporary: true` needs `expires: YYYY-MM-DD`. Use it only for a true
  credential that cannot be secret yet. After the date, the entry is
  ignored. The lint warns 14 days before.
- The lint warns about an entry whose field is gone, is now secret, or no
  longer needs an entry.

## secret-field-lint

| Flag | Meaning |
|---|---|
| `--schema` | Path to `config_schema.json`. Required. |
| `--allowlist-env` | Name of the environment variable that holds the entries as a JSON array. |
| `--allowlist-file` | Path to a file with the entries as a JSON array. |
| `--mode` | `warn` (default): show findings, exit 0. `fail`: exit 1 when there is a finding. |
| `--registry` | Registry API URL for the released-version comparison, `https://dist.conductorone.com/api/v1`. |
| `--connector` | Connector repo name in the registry. Required with `--registry`. |
| `--org` | Connector org in the registry. Default `ConductorOne`. |
| `--format` | `github` (annotations, default when `GITHUB_ACTIONS=true`) or `text`. |

An empty schema, invalid JSON, a schema without `fields`, or an invalid
allowlist exits 2 in both modes, because no check took place. The last line
of each run shows the module version, the mode, and a hash of the allowlist.

## Releasing

1. Merge the change to `main`. The `secretfields` workflow must pass.
2. Tag a `main` commit: `git tag secretfields/vX.Y.Z <commit>` and push the
   tag. Only the bypass actors of the tag ruleset can create these tags.
   `secretfields/v*` tags do not start the baton-sdk release workflow.
3. The `secretfields-tag` workflow checks the tag form, that the commit is on
   `main`, and the tests. It runs after the tag exists, so a failure means:
   delete the tag and tag again.
4. Run the baton-admin fleet scan with the new version, and fix or allowlist
   what it reports.
5. In the same week, move the version in both shared verify workflows and the
   fleet scan in baton-admin.
