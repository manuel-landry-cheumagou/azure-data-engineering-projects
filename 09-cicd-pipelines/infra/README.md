# Environments — parameter files for Project 01's Bicep

These files do **not** duplicate Project 01's infrastructure. They only
supply the per-environment parameter values for the existing Bicep in
`01-adf-retail-etl/infra/main.bicep` (environment, location, SQL login,
database name). The CD workflow and `scripts/deploy.sh` pass the matching
file at deploy time.

| File | Resource group | What is different from dev |
|---|---|---|
| `dev.parameters.json` | `rg-retail-etl-dev` | — |
| `prod.parameters.json` | `rg-retail-etl-prod` | `environment: prod` (drives resource names) |

Dev and prod deploy the **same** Bicep with the **same** database name
(`retaildw`) — they stay separate because each lives in its own resource
group with its own SQL server, storage account, Key Vault, and Data
Factory. If you want prod to look different (another region, a bigger
SQL tier), change it here and in nothing else.

## The SQL admin password is NOT in these files

`sqlAdminPassword` is a secure Bicep parameter with no default. It is
passed at deploy time only:

- GitHub Actions: the `SQL_ADMIN_PASSWORD` repository secret.
- Local runs: the `SQL_ADMIN_PASSWORD` environment variable, or the
  hidden prompt in `scripts/deploy.sh`.

Never add a password to a parameter file. If you need different passwords
per environment, create two secrets (`SQL_ADMIN_PASSWORD_DEV`,
`SQL_ADMIN_PASSWORD_PROD`) and point each job at its own.

## Adding a third environment

1. Copy `dev.parameters.json` to `<name>.parameters.json` and change
   `environment` (and anything else that should differ).
2. Create a GitHub Environment with the same name, add the federated
   credential for it (see the project README, Step 2), and set its
   `RESOURCE_GROUP` variable to `rg-retail-etl-<name>`.
3. Add a job to `.github/workflows/cd-deploy.yml` that mirrors
   `deploy-dev` with the new parameter file.
