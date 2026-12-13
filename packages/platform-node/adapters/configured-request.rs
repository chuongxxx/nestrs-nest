use crate::{NodeTrustProxy, TrustFunction};
use ipnet::IpNet;
use std::{net::IpAddr, sync::Arc};

pub fn compileTrust(value: NodeTrustProxy) -> Result<TrustFunction, String> {
    let entries = match value {
        NodeTrustProxy::Function(f) => return Ok(f),
        NodeTrustProxy::All => return Ok(Arc::new(|_, _| true)),
        // Fastify deliberately does not treat a number as a proxy hop limit.
        NodeTrustProxy::Disabled | NodeTrustProxy::Numeric(_) => return Ok(Arc::new(|_, _| false)),
        NodeTrustProxy::Addresses(entries) => entries,
    };
    let mut nets = Vec::new();
    for item in entries {
        let single = [item.as_str()];
        let group: &[&str] = match item.as_str() {
            "loopback" => &["127.0.0.0/8", "::1/128"],
            "linklocal" => &["169.254.0.0/16", "fe80::/10"],
            "uniquelocal" => &["10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7"],
            _ => &single,
        };
        for addr in group {
            let net = addr
                .parse::<IpNet>()
                .ok()
                .or_else(|| addr.parse::<IpAddr>().ok().map(IpNet::from))
                .ok_or_else(|| format!("Invalid trustProxy address: {addr}"))?;
            nets.push(net);
        }
    }
    Ok(Arc::new(move |address, _| {
        let Ok(ip) = address.parse::<IpAddr>() else {
            return false;
        };
        nets.iter().any(|net| {
            net.contains(&ip)
                || net.contains(&ip.to_canonical())
                || matches!(ip,IpAddr::V4(v4) if net.contains(&IpAddr::V6(v4.to_ipv6_mapped())))
        })
    }))
}
pub fn firstValue(header: &str) -> &str {
    header.split(',').next().unwrap_or_default().trim()
}
