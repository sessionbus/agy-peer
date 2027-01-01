// SPDX-License-Identifier: MIT

package agy

import (
	"slices"
	"testing"

	"github.com/sessionbus/peer-common/host"
)

func TestInteractiveLaunchAliases(t *testing.T) {
	for _, test := range []struct {
		name          string
		args, native  []string
		peer, groups  string
		pass, invalid bool
	}{
		{name: "short identity", args: []string{"-n", "review", "-g", "team", "--group=dev"}, peer: "review", groups: `["team","dev"]`},
		{name: "group lists preserve case and order", args: []string{"-g", "team,review", "--group=Dev,Ops"}, groups: `["team","review","Dev","Ops"]`},
		{name: "group lists preserve literal spacing", args: []string{"-g", "team, review", "--group=review"}, groups: `["team"," review","review"]`},
		{name: "repeated group entries", args: []string{"-g", "team,review", "--group=team,Ops"}, groups: `["team","review","Ops"]`},
		{name: "empty group in list", args: []string{"-g", "team,,review"}, invalid: true},
		{name: "long identity and yolo", args: []string{"--name=review", "-yolo"}, native: []string{"--dangerously-skip-permissions"}, peer: "review", groups: `[]`},
		{name: "split name and double dash yolo", args: []string{"--name", "review", "--yolo"}, native: []string{"--dangerously-skip-permissions"}, peer: "review", groups: `[]`},
		{name: "split resume alias", args: []string{"--resume", testConversation, "-g", "team"}, native: []string{"--conversation", testConversation}, groups: `["team"]`},
		{name: "attached resume alias", args: []string{"--resume=" + testConversation}, native: []string{"--conversation=" + testConversation}, groups: `[]`},
		{name: "native conversation", args: []string{"--conversation", testConversation}, native: []string{"--conversation", testConversation}, groups: `[]`},
		{name: "native flag ordering", args: []string{"--yolo", "--dangerously-skip-permissions=false"}, native: []string{"--dangerously-skip-permissions", "--dangerously-skip-permissions=false"}, groups: `[]`},
		{name: "flag shaped values", args: []string{"--model", "--yolo", "--settings", "--name", "-n", "-yolo", "-g", "--yolo"}, native: []string{"--model", "--yolo", "--settings", "--name"}, peer: "-yolo", groups: `["--yolo"]`},
		{name: "resume as option value", args: []string{"--model", "--resume"}, native: []string{"--model", "--resume"}, groups: `[]`},
		{name: "delimiter", args: []string{"--", "--yolo", "--name", "literal", "--resume=" + testConversation}, native: []string{"--", "--yolo", "--name", "literal", "--resume=" + testConversation}, groups: `[]`},
		{name: "native utility", args: []string{"models", "-yolo", "--name=literal", "--resume=" + testConversation}, native: []string{"models", "-yolo", "--name=literal", "--resume=" + testConversation}, pass: true},
		{name: "native history utility", args: []string{"conversations", "list", "--limit", "3"}, native: []string{"conversations", "list", "--limit", "3"}, pass: true},
		{name: "native shared server utility", args: []string{"server", "status"}, native: []string{"server", "status"}, pass: true},
		{name: "native agent view", args: []string{"agentview", "--needs-you"}, native: []string{"agentview", "--needs-you"}, pass: true},
		{name: "native help", args: []string{"--help", "--name="}, native: []string{"--help", "--name="}, pass: true},
		{name: "empty name", args: []string{"--name="}, invalid: true},
		{name: "missing name", args: []string{"--name"}, invalid: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			args := slices.Clone(test.args)
			env := []string{"AGY_PLAN_TEST=preserved"}
			plan, pass, err := interactivePlan("agy", args, env)
			if !slices.Equal(args, test.args) {
				t.Fatalf("original argv changed to %q", args)
			}
			if test.invalid {
				if err == nil {
					t.Fatal("expected a wrapper flag error")
				}
				return
			}
			if err != nil || pass != test.pass || !slices.Equal(plan.Args, test.native) {
				t.Fatalf("native argv %q, passthrough %t, error %v", plan.Args, pass, err)
			}
			if pass && !slices.Equal(plan.Env, env) {
				t.Fatalf("native environment changed to %q", plan.Env)
			}
			if name, groups := environmentValue(plan.Env, host.NameEnv), environmentValue(plan.Env, host.GroupsEnv); name != test.peer || groups != test.groups {
				t.Fatalf("classified identity %q %q", name, groups)
			}
		})
	}
}
