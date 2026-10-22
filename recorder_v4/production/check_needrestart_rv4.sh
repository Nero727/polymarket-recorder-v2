#!/bin/bash
# What needrestart would decide for the recorder services (QMS #167): loads CONF the way needrestart 3.6 does (its
# conf.d loop evals every CONFD/*.conf and dies on a parse error), then applies needrestart's own rule: the first
# override_rc pattern that matches the unit name decides, else the default (restart).  Prints one line per unit,
# "<unit> <0|1|default> <number of matching patterns>", and exits non-zero if the configuration does not parse.
# Usage: check_needrestart_rv4.sh [CONF [CONFD]]   (defaults: /etc/needrestart/needrestart.conf /etc/needrestart/conf.d)
set -u -o pipefail
CONF=${1:-/etc/needrestart/needrestart.conf}; CONFD=${2:-/etc/needrestart/conf.d}
perl -e '
our %nrconf;
my ($conf, $confd) = @ARGV;
my $t = do { local (@ARGV, $/) = ($conf); <> };
defined $t or die "cannot read $conf\n";
$t =~ s{/etc/needrestart/conf\.d}{$confd}g;
eval $t;
die "configuration error: $@" if $@;
for my $s (qw(recorder_v4.service recorder_v4_aux.service cron.service)) {
    my ($r, $n) = ("default", 0);
    foreach my $re (keys %{$nrconf{override_rc}}) {
        next unless $s =~ /$re/;
        $n++;
        $r = $nrconf{override_rc}->{$re} if $n == 1;
    }
    print "$s $r $n\n";
}' "$CONF" "$CONFD"
