# Associate a recorded Git move after doing more work

Select from outside the clone. No command chooses `HEAD`, republishes a raw log or follows a ref implicitly.

```console
$ day node init
initialized node [..] at [..]/node

$ day node start --bg
node serving in the background (pid [..]) on [..]/run/day/[..].sock

$ day intxt install
intxt's records are installed and enabled ([..]/intxt)

$ sh -ec 'git init -q -b main private-checkout; cd private-checkout; git config user.email a@b.c; git config user.name A; git remote add origin ssh://private.example/hidden; echo before > f; git add f; git commit -qm baseline; git rev-parse HEAD > ../base; "$DAY" intxt capture enable >/dev/null; echo selected >> f; git commit -qam selected; git rev-parse HEAD > ../tip'

$ sh -ec '"$DAY" intxt capture recent --limit 1 | awk "{print \$2}" > selector; test -s selector'

$ sh -ec 'git -C private-checkout commit -q --allow-empty -m unrelated; git -C private-checkout rev-parse HEAD > unrelated; git -C private-checkout switch -q --detach "$(cat base)"; (cd private-checkout && "$DAY" intxt capture git-commit); "$DAY" intxt capture recent --limit 1 | awk "\$3==\"checkout\" {print \$2}" > checkout; test -s checkout; "$DAY" intxt new retrospective > intxt'

$ sh -ec '"$DAY" drawers ls > drawers-before; for bad in unknown:0 "$(cut -d: -f1 selector):99999" "$(cat checkout)"; do if "$DAY" intxt associate "$(cat intxt)" "$bad" --repo example/review >/dev/null 2>&1; then echo "accepted $bad"; exit 1; fi; done; if "$DAY" intxt associate "$(cat intxt)" "$(cat selector)" --repo example/review --base "$(cat unrelated)" >/dev/null 2>&1; then echo "accepted a non-ancestor"; exit 1; fi; "$DAY" drawers ls > drawers-after; cmp drawers-before drawers-after; "$DAY" intxt show "$(cat intxt)" | grep -Fx "no entries"'
no entries

$ sh -ec '"$DAY" intxt associate "$(cat intxt)" "$(cat selector)" --repo example/review --result tested'
[..]

$ sh -ec '"$DAY" intxt show "$(cat intxt)" > shown; grep -F "$(cat base)..$(cat tip)" shown | grep -F "example/review" | grep -F "external"; grep -F "tested" shown; ! grep -E "private-checkout|private.example|refs/heads|$(cat unrelated)|$(cut -d: -f1 selector)" shown'
[..]example/review[..]external[..]
[..]tested[..]

$ day node stop
server stopped (pid [..])

```
