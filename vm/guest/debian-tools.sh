# Sourced by build-kernel.sh. Only extract tools into this build directory.
# Debian 13 amd64 with gcc, make, binutils, libelf1t64 and libssl-dev installed.
while read -r package_hash path; do
    deb=${path##*/}
    if [[ ! -f $deb ]]; then
        curl -fsSL --retry 3 "https://deb.debian.org/debian/pool/main/$path" -o "$deb.tmp"
        mv "$deb.tmp" "$deb"
    fi
    echo "$package_hash  $deb" | sha256sum -c -
    dpkg-deb -x "$deb" tools
done <<'PACKAGES'
d055a11f0f9c5f8fe78b31d502c01dfe46ddf9c24f753aaddadaaff95fcc75ad b/bc/bc_1.07.1-4_amd64.deb
ce6eb1f7aad18850e32d223a68f54bcbe756d74f138c8ec5460ad9d220f4d335 b/bison/bison_3.8.2+dfsg-1+b2_amd64.deb
75f963765232c356d0a2fb70e780dfa9de2425aca036ec60eefb7fc98a2c905b f/flex/flex_2.6.4-8.2+b4_amd64.deb
7a67f944281523d6e3c55c1797449bab223b08665cc6ad8b51293056b65d9bd6 e/elfutils/libelf-dev_0.192-4_amd64.deb
221b3e224708c1da2a1a88b6824380593579b2254ae7d914afa14cbd5d343334 m/m4/m4_1.4.19-8_amd64.deb
PACKAGES
prefix=$PWD/tools/usr
ln -sf /usr/lib/x86_64-linux-gnu/libelf.so.1 "$prefix/lib/x86_64-linux-gnu/libelf.so.1"
export PATH="$prefix/bin:$PATH" M4="$prefix/bin/m4" BISON_PKGDATADIR="$prefix/share/bison"
export C_INCLUDE_PATH="$prefix/include" LIBRARY_PATH="$prefix/lib/x86_64-linux-gnu"
