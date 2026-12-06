package mesh.publish

deny contains msg if {
  not input.team.name
  msg := "contract has no owning team"
}

deny contains msg if {
  some obj in input.schema
  some col in obj.properties
  col.classification == "restricted"
  not input.access_policy
  msg := sprintf("%s is personal data: no access policy",
                 [col.name])
}
