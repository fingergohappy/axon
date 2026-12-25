%global debug_package %{nil}

Name:           axon
Version:        %{pkg_version}
Release:        %{pkg_release}%{?dist}
Summary:        Decentralized Rust Agent Mesh daemon, native PTY host, and cross-machine dispatch bus
License:        MIT
URL:            https://github.com/fingergohappy/axon

%description
Axon is a zero-SPOF, single-binary Rust daemon and CLI providing native PTY
hosting (axon-shim), owner-authoritative P2P mesh routing, cross-machine agent
dispatch and watchdog supervision, global search, session history resume, and
opt-in reboot persistence.

%install
mkdir -p %{buildroot}%{_bindir}
mkdir -p %{buildroot}%{_datadir}/zsh/site-functions
mkdir -p %{buildroot}%{_docdir}/%{name}
mkdir -p %{buildroot}%{_licensedir}/%{name}
install -m 0755 %{bin_path} %{buildroot}%{_bindir}/axon
install -m 0644 %{src_dir}/completions/_axon %{buildroot}%{_datadir}/zsh/site-functions/_axon
install -m 0644 %{src_dir}/README.md %{buildroot}%{_docdir}/%{name}/README.md
install -m 0644 %{src_dir}/README.zh-CN.md %{buildroot}%{_docdir}/%{name}/README.zh-CN.md
install -m 0644 %{src_dir}/LICENSE %{buildroot}%{_licensedir}/%{name}/LICENSE

%files
%{_bindir}/axon
%{_datadir}/zsh/site-functions/_axon
%doc %{_docdir}/%{name}/README.md
%doc %{_docdir}/%{name}/README.zh-CN.md
%license %{_licensedir}/%{name}/LICENSE
