---
values:
  customer: string
  tone:
    type: string
    default: friendly
    description: how the agent speaks
  vip:
    type: boolean
    default: false
---
You help {{.customer}}. Be {{.tone}}.
{{- if .vip}} Offer a call back.{{end}}
