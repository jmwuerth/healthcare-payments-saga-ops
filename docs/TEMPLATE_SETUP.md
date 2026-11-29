# Template setup checklist

After creating a repository from this template, complete these steps before inviting contributors.

## 1. Ownership and governance

- [ ] Replace every owner entry in `.github/CODEOWNERS` with your own handle or a team you own. Code owners must have **write access** in the new repository to be assigned automatically. Until you do this, the dual-control review gate is inactive; copies do not request review from the template author.
- [ ] Update the review-gate wording in `AGENTS.md` and `README.md` if you change the ownership model.
- [ ] Confirm the security-reporting path in `SECURITY.md` reaches a maintainer in the new repository. It intentionally contains no link to the template author's account.

## 2. Repository references

- [ ] The CI badge in `README.md` is neutral. Point it at your own workflow badge if you want live status.
- [ ] Replace `<template-owner>` in the `gh repo create --template` example in `README.md` with the account that published the template.
- [ ] In `docs/blueprints/provision-service-workflow.yml`, check that `OWNER` and `TEMPLATE_REPO` match your organization.

## 3. Notification settings (recommended)

GitHub notifications are account-wide, not per template. Being @mentioned in a public issue, pull request, or discussion will notify you and subscribe you to that thread. @mentions in **commit messages no longer notify** (GitHub retired them on 2025-12-08).

- [ ] At <https://github.com/notifications>, open **Manage notifications → Notification settings**.
- [ ] Under **Participating and @mentions**, disable **Email** and keep **On GitHub** if you still want inbox visibility.
- [ ] Under **System → Actions**, choose **Don't notify** unless you want workflow-run emails.
- [ ] Disable automatic watching of repositories where you have push access, so collaborator invitations do not subscribe you.
- [ ] For a specific noisy repository, use **Watch → Ignore** (plain **Unwatch** does not stop mentions).
- [ ] For a specific person, use Settings → Access → Moderation → **Blocked users**; blocked users cannot send you notifications, including @mentions.
- [ ] If you filter GitHub mail, note that as of the 2026-12-01 notification rollout, emails carry all applicable notification reasons and reason priority changed. Recheck any rule based on `Cc: mention@noreply.github.com` or `List-Id`.

See GitHub's [notification configuration guide](https://docs.github.com/en/subscriptions-and-notifications/get-started/configuring-notifications) and [subscription guide](https://docs.github.com/en/subscriptions-and-notifications/how-tos/managing-subscriptions-for-activity-on-github/managing-your-subscriptions) for details.
