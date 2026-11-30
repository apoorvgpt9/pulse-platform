# TFLint for infra/terraform/aws (make iac-validate). The bundled Terraform ruleset, recommended preset plus the
# documentation and naming rules; the AWS ruleset plugin needs a GitHub download at `tflint --init` and runs in
# CI only (.github/workflows/iac.yml).
plugin "terraform" {
  enabled = true
  preset  = "recommended"
}

rule "terraform_documented_variables" {
  enabled = true
}

rule "terraform_documented_outputs" {
  enabled = true
}

rule "terraform_naming_convention" {
  enabled = true
}
