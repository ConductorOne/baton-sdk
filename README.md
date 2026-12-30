![Baton Logo](./docs/images/baton-logo.png)

# `baton-sdk` & Baton CLI [![Go Reference](https://pkg.go.dev/badge/github.com/conductorone/baton-sdk.svg)](https://pkg.go.dev/github.com/conductorone/baton-sdk) ![main ci](https://github.com/conductorone/baton-sdk/actions/workflows/main.yaml/badge.svg)

This repository contains the **Baton SDK** (`baton-sdk`), libraries and helpers for building Baton connectors, and the **`baton` command-line utility** for working with connector output (C1Z files): listing resources, grants, diffs, export, and more.

The Baton toolkit gives developers the ability to extract, normalize, and interact with workforce identity data such as user accounts, permissions, roles, groups, resources, and more. Through the Baton CLI, developers can audit infrastructure access on-demand, run diffs, and extract access data. That supports automating user access reviews, exports into SIEMs, real-time visibility, and many other use cases.

Baton is structured as a toolkit of related command line tools. For each data source there is a "connector", such as `baton-github` for interacting with GitHub's API. A connector exports data in a format that the `baton` tool can understand, transform, and use to perform operations on the application.

## :tada: :tada: Launching Baton as an Open Source Project!

- [Announcing Baton, an Open Source Toolkit for Auditing Infrastructure User Access](https://www.conductorone.com/blog/announcing-baton-open-source-for-auditing-infrastructure-access/)
- [Technical Deep Dive: Using Baton to Audit Infrastructure Access](https://www.conductorone.com/blog/technical-deep-dive-using-baton-to-audit-infrastructure-access/)
- [Baton and the Journey to Identity Security and Unified Access Control](https://www.conductorone.com/blog/baton-journey-to-identity-security-and-unified-access/)

## What can you do with Baton?

As a generic toolkit for auditing access, Baton can be used for many use cases, such as:

- [Export GitHub access updates to a CSV file using Baton](https://www.conductorone.com/docs/baton/github_integration/)
- [Use Baton to get Splunk alerts when a new Github admin is added](https://www.conductorone.com/docs/baton/siem_integration/)
- [Set up a daily check for GitHub user rights updates using Baton](https://www.conductorone.com/docs/baton/github_action_schedule/)
- [Diff access rights from two SaaS systems with Baton](https://www.conductorone.com/docs/baton/saas_integration/)
- Finding all AWS IAM Users with a specific IAM Role
- Auditing Github Repo Admins
- Finding users in apps that aren't in your IdP
- Detecting differences or changes in permissions in GitHub or AWS
- Discovering all access for an user or account across all SaaS and IaaS systems
- Calculating the effective access of a user based on group membership

These are just a few of the use cases that Baton can be leveraged for.

## Building connectors (`baton-sdk`)

The `baton-sdk` is a collection of libraries and helpers to help you work with upstream services and gather relevant authentication and authorization data.

See the [example](https://github.com/ConductorOne/baton-demo) for more details.

`sdk.Version` is a string variable initialized from the SDK dependency's Go build
information, including vendored builds and commit pseudo-versions. Same-module
versioned replacements report the replacement version. Forks, local replacements,
SDK tests, and builds without SDK module information report `v0.0.0-dev`.
This identifies the selected module version, not verified source bytes.
The sync-ID annotation gate treats `v0.0.0-dev` as a current development build;
versioned builds, including pseudo-versions, use semantic ordering against
`v0.4.3`.

The weekly and manually dispatched `govulncheck` workflow reports reachable
vulnerabilities in its run summary without changing the repository. Findings or
scan errors fail the run; a separate job sends a Datadog error event. Dependency
fixes come from GitHub security updates; Go toolchain fixes require a manual
`go` directive update.

## Trying it out: Find all GitHub repo admins

Baton can be installed via Homebrew:

```
brew install conductorone/baton/baton conductorone/baton/baton-github
```

### Baton has also a flake available

Add this repository as an input and install it:

```
{
  inputs = {
    nixpkgs.url = "https://flakehub.com/f/NixOS/nixpkgs/*";

    baton.url = "github:ConductorOne/baton-sdk";
  };

  outputs =
    {
      nixpkgs,
      baton,
    }:
    {
      devShells = {
        x86_64-linux = {
          default = nixpkgs.mkShell {
            packages = [
              baton.packages.x86_64-linux.default
            ];
          };
        };
      };
    };
}
```

Once installed, you can audit GitHub access with the following:

```
# Run the baton github connector
baton-github
# Output the resources discovered
baton resources
# Output the same data to JSON and parse it with jq
baton resources -o json | jq '.resources[].resource.displayName'
```

We have also recorded a short video exploring some of the data Baton can extract from Github:
[![Alt Video demo of using Baton with Github](./docs/images/baton-github-video.jpg)](http://www.youtube.com/watch?v=mgoPNvIc1U8 "VIDEO: Using Baton - How to export account and access data from GitHub")

## `baton` command line usage

```
baton is a utility for working with the output of a baton-based connector

Usage:
  baton [command]

Available Commands:
  access         List effective access for a user
  completion     Generate the autocompletion script for the specified shell
  diff           Perform a diff between sync runs
  entitlements   List entitlements
  export         Export data from the C1Z for upload
  grants         List grants
  help           Help about any command
  principals     List principals
  resource-types List resource types for the latest (or current) sync
  resources      List resources for the latest sync
  stats          Simple stats about the c1z

Flags:
  -f, --file string            The path to the c1z file to work with. (default "sync.c1z")
  -h, --help                   help for baton
  -o, --output-format string   The format to output results in: (console, json) (default "console")
  -v, --version                version for baton

Use "baton [command] --help" for more information about a command.
```

## Building Protobufs

To build changes to any protocol buffers, run `make protogen` - this requires an installation of `buf` in `$PATH`.

## Testing

Run `make help` to see the available test and confidence suites. See
[docs/TESTING.md](./docs/TESTING.md) for the distinction between CI,
pre-release, nightly, benchmark, and production-scale checks.

## Learn more about Baton

The [Baton documentation site contains more documentation and example use cases](https://www.conductorone.com/docs/baton/intro/).

## Contributing, support and issues

baton-sdk is open source under the Apache 2.0 license. We don't accept external pull requests. If you hit a bug or have an idea, open a [GitHub issue on baton-sdk](https://github.com/ConductorOne/baton-sdk/issues) or contact [C1 support](mailto:support@c1.ai), and tell us in your own words. If we agree, we'll build it. Report security issues privately to [security@conductorone.com](mailto:security@conductorone.com).

See [CONTRIBUTING.md](./CONTRIBUTING.md).
