package authz_test

import data.authz
import rego.v1

test_granted if authz.allow with input as {"agent": "risk", "action": "tool.call", "resource": "lookup_counterparty"}

# Outcomes are the gateway's, repairs are the reconciler's. No agent may publish either.
test_agents_cannot_publish_authority if {
	every name, _ in data.grants {
		every topic in ["message.outcome", "message.accepted", "message.exception"] {
			not authz.allow with input as {"agent": name, "action": "event.publish", "resource": topic}
		}
	}
}

test_planner_cannot_review_its_own_proposal if {
	not authz.allow with input as {"agent": "planner", "action": "event.publish", "resource": "message.reviewed"}
}

test_reviewers_cannot_read_the_ledger if {
	some role in ["validation", "risk"]
	not authz.allow with input as {"agent": role, "action": "tool.call", "resource": "get_exception_evidence"}
}

test_unknown_agent_is_denied if {
	d := authz.decision with input as {"agent": "ghost", "action": "tool.call", "resource": "get_policy"}
	d == {"allow": false, "reason": "unknown agent"}
}
