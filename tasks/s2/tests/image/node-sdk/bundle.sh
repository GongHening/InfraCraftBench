set -euo pipefail
bundle=/opt/s2-python
test "$(/usr/bin/python3.12 --version)" = 'Python 3.12.3'
mkdir -p "$bundle/bin" "$bundle/lib"
cp -a /usr/lib/python3.12 "$bundle/lib/"
cp -L /usr/bin/python3.12 "$bundle/bin/"
cp -L /lib64/ld-linux-x86-64.so.2 "$bundle/lib/"
{
    ldd /usr/bin/python3.12
    find /usr/lib/python3.12 -type f -name '*.so' -exec ldd {} \;
} | awk '/=> \/[^ ]+/ {print $3}' | sort -u | while read -r dependency; do
    cp -L "$dependency" "$bundle/lib/${dependency##*/}"
done
