# The user is the last thing that the image creates.
. /opt/sybase/SYBASE.sh
printf 'use testdb\ngo\nselect 6 * 7\ngo\n' | isql -Utester -Pguest1234 -SMYSYBASE | grep -qw 42
