# Every privileged action of an agent is decided here. Anything not granted in data.json is denied.
package authz

import rego.v1

default allow := false

allow if input.resource in data.grants[input.agent].allow[input.action]

reason := "granted" if allow

reason := "unknown agent" if not data.grants[input.agent]

reason := sprintf("%s may not %s %s", [input.agent, input.action, input.resource]) if {
	data.grants[input.agent]
	not allow
}

decision := {"allow": allow, "reason": reason}
