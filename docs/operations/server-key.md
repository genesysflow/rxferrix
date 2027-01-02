# Replace the server key

`auth_secret.key` in the data directory is the server's key. It signs sessions and file links, encrypts stored secrets such as the SMTP password, and proves to other servers that this one belongs to them. Whoever has it can sign in as any user or administrator.

Replace it when someone may have it who shouldn't: a server or disk was stolen, a backup made with `--include-secret` got out, or someone with access to the machines has left. Nobody is signed out, and everything stored stays readable.

Don't replace the file by hand. That signs everyone out, makes the stored secrets unreadable, and cuts servers off from each other.

## From the dashboard

Open **Settings → Server key** and select **Replace the key**. You need your password: someone who has the old key can make a token, but doesn't know that.

- **One server** has a new key at once, and uses it after a restart. Started with `--restart-exit-code` under systemd or Docker, it restarts by itself. Otherwise you do that.
- **Several servers** (`--servers`): copy one file where the page says so, and keep the page open. The servers then change their files and restart one after another, three times, while the app goes on. The primary is always the last. If you close the page, or something is in the way, go on there later.

You copy the file yourself because the servers never send a key to each other. They recognize each other by the old key, so whoever has that could ask for the new one.

On Kubernetes the file comes from a secret, which a server can't change, and a server with followers can't check theirs. The page says so. Use the commands below.

## One server

With no followers, one command does it:

```sh
./my-app key replace --dir /var/lib/my-app
```

Then restart the server, or start it again with `serve --takeover` for no downtime. The old key works until then.

Apps in a browser notice nothing: their access token is refused once, and they get another one by themselves. Clients that you wrote without the client library have to refresh on a 401, as they do when a token expires.

## Several servers, or followers

A server only talks to others that have its key, so they change it in three steps. In each step you change the file on every server, then restart them one after another, each once the one before is back. The app goes on meanwhile.

If a server was stolen, first [remove it](/operations/several-servers#add-or-remove-servers) from the list.

1. **Make the new key.** Servers accept it from now on, but still use the old one.

   ```sh
   ./my-app key new --dir /var/lib/my-app
   ```

   Run this on one server only. Copy its `auth_secret.key` over a secure channel into the data directory of every other server, followers included. Then restart them.

2. **Use it.** Servers sign and encrypt with the new key, and still accept the old one. Run this on every server, then restart them:

   ```sh
   ./my-app key use --dir /var/lib/my-app
   ```

3. **Lock the old key out.** Run this on every server, then restart them:

   ```sh
   ./my-app key finish --dir /var/lib/my-app
   ```

Once the last server has restarted, the old key is of no use. **Until then it still works**, so don't wait between the steps after a theft.

`key status --dir DIR` says which step a file is at, and what comes next. With `--servers`, `key` asks the servers first, and refuses a step while one of them isn't as far as it has to be. `servers list` shows which keys each of them uses. `key replace` refuses on a server that has followers. Whether they have the file isn't checked: make sure that each has restarted with the file.

If a server is away and you go on with `--force`, it can't connect when it comes back. Copy the file of another server to it, and restart it.

### On Kubernetes

Three rollouts. The first command prints the next version of the file, which goes into the secret that all pods have:

```sh
(
  set -e
  umask 077
  for step in new use finish; do
    kubectl exec rxferrix-0 -- /app key $step --dir /data --print > auth_secret.key
    kubectl create secret generic rxferrix-key --from-file=auth_secret.key \
      --dry-run=client -o yaml | kubectl replace -f -
    kubectl rollout restart statefulset/rxferrix
    kubectl rollout status statefulset/rxferrix
  done
)
```

Keep the last `auth_secret.key` in a safe place, as you did with the first one.

## What a new key can't undo

The old key is of no use from then on. What someone has already read or done with it stays:

- **Secrets that were stored.** With a copy of the database, the old key opens them. Change them where they come from: the SMTP password, OAuth client secrets, S3 credentials, and the values on the **Environment** page.
- **Two-factor secrets** are stored the same way. Reset them for administrators, and ask users who need the protection to set theirs up again.
- **Password hashes** are in every copy of the database. They are slow to guess, but weak passwords can be found.
- **What was done as an administrator.** Look through the audit log and the list of administrators on the dashboard, and remove what you don't know. Sessions that were opened with the old key go on as well: `admin reset-password` ends those of an administrator, and the **Users** page those of a user.

## What stops working

- Signed file links and upload links from before stop working with the last step (`finish`, or `replace`). Pages that are open get new ones when they reconnect. If you have sent out signed links that last for days, wait for them to expire before `finish`.
- Someone who was in the middle of a sign-in with a second factor, or with another provider, has to start it again.

## Backups

A backup from before opens with the new file: it keeps what is needed to read older data, but can't sign anything with it. Restoring a backup that was made with `--include-secret` doesn't bring its old key back, as long as the data directory has the new file.

To restore on a new machine, copy the current `auth_secret.key` into the data directory first. Replace the copy that you keep in a safe place after each change.

**RxFerrix 0.28 and older can't read the new file** (it has more than one line) and won't start with it, so you can't go back to them after this. Finish an [upgrade](/operations/upgrading) first, and be sure that you want to keep it. To be able to go back all the same, make a backup with `--include-secret` before you replace the key: [restoring it](/operations/upgrading#go-back-to-an-earlier-version) with the old version brings back the old key too, and what has been written since is lost.
