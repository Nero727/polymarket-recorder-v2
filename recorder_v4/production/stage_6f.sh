#!/bin/bash
# Stage recorder v4 revision 6f for deployment (QMS #109 E2).  Changes nothing the running recorder uses.
# The workstation first copies the five changed files (book_poller.py, raw_capture.py, test_recorder_v4.py,
# SPEC_V4.md, SHA256SUMS) of commit 8435a17 into /home/ubuntu/rv4_6f_incoming.  This script then
#   1. verifies the installed package is revision 6e (all 16 pins, manifest 8eeb80b0...);
#   2. builds the full 16-file 6f package in /home/ubuntu/rv4_6f_stage (installed 6e + the five files) and verifies all
#      16 pins against the 6f manifest 09b5e437...;
#   3. keeps the five 6e files plus a release note as rollback copies in /home/ubuntu/rv4_6e_rollback;
#   4. checks the staged files are mode 644 like the installed ones: the service reads /home/ubuntu/rv4 through its
#      sandbox bind mount (it cannot traverse /home/ubuntu itself), and deploy_6f.sh installs with mode 644.
# Run as: ssh PolyBot 'bash -s' < stage_6f.sh
set -u -o pipefail
umask 022
R=/home/ubuntu/rv4; I=/home/ubuntu/rv4_6f_incoming; S=/home/ubuntu/rv4_6f_stage; B=/home/ubuntu/rv4_6e_rollback
NEW_MAN=09b5e4378097f11acc9ba2dcc38dc6f8b642e1fc8160967501eb50579a0fa94a
OLD_MAN=8eeb80b05e42ab8c3a6cf7b3fefd83d5af8843e0c62d8a9f885ed8b1e8805e1b
FILES="book_poller.py raw_capture.py test_recorder_v4.py SPEC_V4.md SHA256SUMS"
die() { echo "STOP: $*" >&2; exit 1; }
[ ! -e $S ] && [ ! -e $B ] || die "stage or rollback directory exists (run once)"
for f in $FILES; do [ -f $I/$f ] || die "incoming $f missing"; done
[ "$(sha256sum $I/SHA256SUMS | cut -c1-64)" = "$NEW_MAN" ] || die "incoming SHA256SUMS is not the 6f manifest"
[ "$(sha256sum $R/SHA256SUMS | cut -c1-64)" = "$OLD_MAN" ] || die "installed package is not 6e"
(cd $R && sha256sum -c --quiet SHA256SUMS) || die "installed 6e pins"
mkdir -m 755 $S || die "stage directory"
(cd $R && tar --exclude=./.venv --exclude=__pycache__ -cf - .) | (cd $S && tar -xf -) || die "copy installed package"
for f in $FILES; do cp $I/$f $S/$f || die "stage $f"; done
(cd $S && sha256sum -c --quiet SHA256SUMS) || die "staged 6f pins"
[ "$(cd $S && wc -l < SHA256SUMS)" = "16" ] || die "staged manifest does not list 16 files"
mkdir -m 755 $B || die "rollback directory"
for f in $FILES; do cp -p $R/$f $B/$f || die "rollback copy $f"; done
(cd $B && for f in $FILES; do cmp -s $f $R/$f || exit 1; done) || die "rollback copies differ"
printf 'rollback copies of the five revision-6e files replaced by 6f (installed manifest %s), %s\n' "$OLD_MAN" \
  "$(date -u +%FT%TZ)" > $B/RELEASE_6e.txt
for f in $FILES; do [ "$(stat -c %a $S/$f)" = "644" ] && [ "$(stat -c %a $R/$f)" = "644" ] || die "mode of $f is not 644"; done
echo "staged: 6f verified (16 pins, $NEW_MAN), 6e rollback copies kept in $B"
