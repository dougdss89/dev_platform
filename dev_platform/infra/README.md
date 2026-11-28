# infra/ — platform & governance as Terraform

Terraform owns the **platform/UC infra** (catalog, schemas, volumes, service
principal, grants). The **DABs bundle** (parent dir) owns the **workloads**
(jobs + wheel). A resource is managed by **one** of them, never both.

## Local usage

```bash
cd infra
terraform init                 # downloads the databricks provider, writes the lock
terraform plan                 # shows what would change (read-only)
terraform apply                # creates/updates (asks for confirmation)
terraform destroy              # tears the managed resources down
```

Auth uses the Databricks CLI profile in `var.databricks_profile` (default `doug`).

### Prd workspace

Prd runs in its own workspace, so point Terraform at the `prd` profile and
enable the managed landing volume (prd only):

```bash
terraform plan -var databricks_profile=prd \
  -var create_landing_volume=true \
  -var sp_application_id=<prd service principal application id>
```

Prd ingests the landing data that dev shares through Delta Sharing (catalog
`landing_from_dev`, created from the share, read-only). Add
`-var grant_shared_landing=true` so the service principal can read it
(`shared_landing.tf`); the bundle's prod target already points `landing_catalog` at it.

The prd catalogs were created outside Terraform (Default Storage) and imported;
`ignore_changes` on `storage_root` and `prevent_destroy` keep them from being
replaced. Use a separate state per workspace (`terraform.tfstate.d/`).

## Roadmap for this dir

1. Replace the demo schema with the real `raw` / `trusted` / `enriched` schemas,
   and remove them from the bundle's `conf/schemas.yml`.
2. Add the service principal + UC grants (replacing the manual `GRANT` SQL).
3. Move state to a remote backend before any team use.
4. Run `terraform plan`/`apply` in CI (GitHub Actions) ahead of `bundle deploy`,
   authenticating as the service principal (env vars, no profile).
