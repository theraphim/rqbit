%define debug_package %{nil}

Name:           rqbit
Version:        9.1.0
Release:        1%{?dist}
Summary:        BitTorrent client and server

License:        Apache-2.0
URL:            https://github.com/theraphim/rqbit
Source0:        %{name}-%{version}.tar.gz

BuildRequires:  cargo, rust, gcc, gcc-c++, cmake, make, openssl-devel, pkgconf-pkg-config, /usr/bin/node, /usr/bin/npm

%description
A BitTorrent command line client and server written in Rust.

%prep
%setup -q

%build
cargo build --release --locked --bin rqbit

%install
%{__install} -D -m 0755 target/release/rqbit %{buildroot}%{_bindir}/rqbit

%files
%license LICENSE
%{_bindir}/rqbit

%changelog
* Tue Dec 15 2026 Paul Komkoff <i@stingr.net> 9.1.0-1
- Initial RPM package for rqbit 9.1.0
