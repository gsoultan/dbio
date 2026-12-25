//! The connect phase: TNS CONNECT and its answer, the advanced networking
//! option negotiation, and TTC's protocol and data type negotiations.

use crate::config::NativeSecurity;
use crate::conn::Core;
use crate::error::{DbError, Error, Result};
use crate::proto::*;
use crate::typerep::{TYPE_REPS, TYPE_REPS_1100, TYPE_REPS_1200};
use dbio_core::connect::Connect;

/// What the negotiations settled.
#[derive(Debug, Default)]
pub(crate) struct Caps {
    /// The TTC field version both sides speak.
    pub(crate) ttc: u8,
    /// End-of-call status in summaries.
    pub(crate) eos: bool,
    pub(crate) fsap: bool,
    /// Chunk lengths of long byte strings are compressed integers.
    pub(crate) big_chunks: bool,
    pub(crate) charset: u16,
    pub(crate) ncharset: u16,
    pub(crate) compile: Vec<u8>,
    pub(crate) runtime: Vec<u8>,
    /// The longest `VARCHAR2` the server takes: 32767 with
    /// `MAX_STRING_SIZE = EXTENDED`, else 4000.
    pub(crate) max_varchar: usize,
    /// Zoned timestamps are sent with their local fields.
    pub(crate) tz_local: bool,
    flags: u8,
}

/// Where a REDIRECT sends the connection.
pub(crate) struct Redirect {
    pub(crate) host: String,
    pub(crate) port: u16,
}

const ANO_MAGIC: u32 = 0xdead_beef;
const ANO_VERSION: u32 = 0x0b20_0200;
/// The time zone file version the client claims.
const CLIENT_TZ_VERSION: u32 = 0x20;

fn be16(out: &mut Vec<u8>, v: u16) {
    out.extend_from_slice(&v.to_be_bytes());
}
fn be32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_be_bytes());
}

impl<S: Connect> Core<S> {
    /// Sends CONNECT with the connect descriptor and reads the answer:
    /// `None` once the listener accepts, or where a REDIRECT sends it.
    pub(crate) async fn tns_connect(&mut self, descriptor: &str) -> Result<Option<Redirect>> {
        const OFFSET: usize = 70;
        let data = descriptor.as_bytes();
        if data.len() > u16::MAX as usize {
            return Err(Error::Config("a connect descriptor too long"));
        }
        let mut body = [0u8; OFFSET - 8];
        body[0..2].copy_from_slice(&TNS_VERSION.to_be_bytes());
        body[2..4].copy_from_slice(&TNS_LO_VERSION.to_be_bytes());
        body[4..6].copy_from_slice(&(1u16 | 2048).to_be_bytes());
        body[6..8].copy_from_slice(&(SDU.min(0xffff) as u16).to_be_bytes());
        body[8..10].copy_from_slice(&0xffffu16.to_be_bytes());
        body[10] = 79; // NT protocol characteristics
        body[11] = 152;
        body[14..16].copy_from_slice(&1u16.to_be_bytes()); // for the byte order
        body[16..18].copy_from_slice(&(data.len() as u16).to_be_bytes());
        body[18..20].copy_from_slice(&(OFFSET as u16).to_be_bytes());
        body[24] = 1; // ACFL0
        body[25] = 1; // ACFL1
        body[50..54].copy_from_slice(&SDU.to_be_bytes());
        body[54..58].copy_from_slice(&SDU.to_be_bytes());
        let mut first = Vec::with_capacity(OFFSET + data.len());
        first.extend_from_slice(&body);
        let inline = data.len() <= 230;
        if inline {
            first.extend_from_slice(data);
        }
        let mut rest = Vec::new();
        if !inline {
            // A long descriptor follows the CONNECT in a data packet.
            rest.extend_from_slice(&[0, 0]);
            rest.extend_from_slice(data);
        }
        let mut resends = 0;
        loop {
            self.io.send_packet(PKT_CONNECT, &first).await?;
            if !inline {
                self.io.send_packet(PKT_DATA, &rest).await?;
            }
            let (typ, s, e) = self.io.packet().await?;
            match typ {
                PKT_RESEND => {
                    resends += 1;
                    if resends > 3 {
                        return Err(Error::Protocol("the listener asked for CONNECT again and again"));
                    }
                }
                PKT_ACCEPT => {
                    self.accept(s, e)?;
                    return Ok(None);
                }
                PKT_REFUSE => return Err(refused(self.io.packet_body(s, e))),
                PKT_REDIRECT => return self.redirect(s, e).await.map(Some),
                _ => return Err(Error::Protocol("an unexpected packet in answer to CONNECT")),
            }
        }
    }

    fn accept(&mut self, s: usize, e: usize) -> Result<()> {
        let b = self.io.packet_body(s, e);
        let (Some(&[v0, v1]), Some(&[d0, d1]), Some(&[f0, f1])) = (b.get(0..2), b.get(4..6), b.get(14..16)) else {
            return Err(Error::Protocol("an ACCEPT too short"));
        };
        let version = u16::from_be_bytes([v0, v1]);
        if version < TNS_LO_VERSION {
            return Err(Error::Auth("the server speaks a TNS version older than Oracle 8"));
        }
        let mut sdu = u16::from_be_bytes([d0, d1]) as usize;
        if version >= 315 {
            if let (Some(&[a, b2, c, d]), Some(&[e0, e1, e2, e3])) = (b.get(24..28), b.get(28..32)) {
                sdu = u32::from_be_bytes([a, b2, c, d]) as usize;
                let tdu = u32::from_be_bytes([e0, e1, e2, e3]) as usize;
                sdu = sdu.min(tdu);
            }
        }
        self.acfl = (f0, f1);
        self.io.sdu = sdu.clamp(512, MAX_PACKET);
        self.io.large = version >= 315;
        Ok(())
    }

    async fn redirect(&mut self, s: usize, e: usize) -> Result<Redirect> {
        let b = self.io.packet_body(s, e);
        let Some(&[n0, n1]) = b.get(0..2) else {
            return Err(Error::Protocol("a REDIRECT too short"));
        };
        let n = u16::from_be_bytes([n0, n1]) as usize;
        let addr = match b.get(4..4 + n).filter(|_| n > 0) {
            Some(a) => a.to_vec(),
            None => {
                // The address follows in a data packet.
                let (_, s, e) = self.io.packet().await?;
                self.io.packet_body(s, e).get(2..).unwrap_or_default().to_vec()
            }
        };
        let end = addr.iter().position(|&c| c == 0).unwrap_or(addr.len());
        let text = String::from_utf8_lossy(addr.get(..end).unwrap_or_default()).into_owned();
        parse_address(&text).ok_or_else(|| Error::Protocol("a REDIRECT to an address that does not parse"))
    }

    /// Whether the server asked for the advanced negotiation.
    pub(crate) fn wants_ano(&self) -> bool {
        let (f0, f1) = self.acfl;
        f0 & 1 != 0 && f0 & 4 == 0 && f1 & 8 == 0
    }

    /// The advanced networking option negotiation: native encryption and
    /// checksums as `enc` and `sum` ask, keyed by Diffie-Hellman when the
    /// server turns either on; no external authentication.
    pub(crate) async fn ano(&mut self, enc: NativeSecurity, sum: NativeSecurity, kerberos: bool) -> Result<()> {
        use crate::ano::{AES128, AES192, AES256, SHA256, SHA384, SHA512};
        let offer = |level: NativeSecurity, algs: [u8; 3], out: &mut [u8; 4]| -> usize {
            let list: &[u8] = match level {
                NativeSecurity::Rejected => &[0],
                NativeSecurity::Accepted => &[0, algs[0], algs[1], algs[2]],
                NativeSecurity::Requested => &[algs[0], algs[1], algs[2], 0],
                NativeSecurity::Required => &algs,
            };
            if let Some(o) = out.get_mut(..list.len()) {
                o.copy_from_slice(list);
            }
            list.len()
        };
        let (mut encs, mut sums) = ([0u8; 4], [0u8; 4]);
        let ne = offer(enc, [AES256, AES192, AES128], &mut encs);
        let ns = offer(sum, [SHA256, SHA384, SHA512], &mut sums);
        let (encs, sums) = (encs.get(..ne).unwrap_or_default(), sums.get(..ns).unwrap_or_default());
        let io = &mut self.io;
        io.begin();
        let o = &mut io.wbuf;
        be32(o, ANO_MAGIC);
        let krb = if kerberos { 5 + 4 + 9 } else { 0 };
        be16(o, (13 + 50 + 28 + krb + (25 + ne) + (20 + ns)) as u16);
        be32(o, ANO_VERSION);
        be16(o, 4);
        o.push(0);
        // Supervisor: version, connection id, the services in use.
        ano_header(o, 4, 3);
        ano_sub(o, 5, &ANO_VERSION.to_be_bytes());
        ano_sub(o, 1, &[0, 0, 16, 28, 102, 236, 40, 234]);
        let mut arr = [0u8; 18];
        arr[..4].copy_from_slice(&ANO_MAGIC.to_be_bytes());
        arr[4..6].copy_from_slice(&3u16.to_be_bytes());
        arr[6..10].copy_from_slice(&4u32.to_be_bytes());
        for (d, s) in arr[10..].chunks_exact_mut(2).zip([4u16, 1, 2, 3]) {
            d.copy_from_slice(&s.to_be_bytes());
        }
        ano_sub(o, 1, &arr);
        // Authentication: Kerberos, or none.
        ano_header(o, 1, if kerberos { 5 } else { 3 });
        ano_sub(o, 5, &ANO_VERSION.to_be_bytes());
        ano_sub(o, 3, &0xe0e1u16.to_be_bytes());
        ano_sub(o, 6, &0xfcffu16.to_be_bytes());
        if kerberos {
            ano_sub(o, 2, &[1]);
            ano_sub(o, 0, b"KERBEROS5");
        }
        // Encryption and integrity: what the settings offer.
        ano_header(o, 2, 3);
        ano_sub(o, 5, &ANO_VERSION.to_be_bytes());
        ano_sub(o, 1, encs);
        ano_sub(o, 2, &[1]);
        ano_header(o, 3, 2);
        ano_sub(o, 5, &ANO_VERSION.to_be_bytes());
        ano_sub(o, 1, sums);
        io.send().await?;
        io.start_reply();
        let reply = io
            .parse(false, |r| {
                if r.u32be()? != ANO_MAGIC {
                    return Err(Stop::Bad("a bad advanced negotiation reply"));
                }
                r.skip(6)?;
                let count = r.u16be()?;
                r.u8()?;
                let mut got = AnoReply::default();
                for _ in 0..count {
                    let service = r.u16be()?;
                    let subs = r.u16be()?;
                    let code = r.u32be()?;
                    if code != 0 {
                        got.refused = Some(code);
                        return Ok(got);
                    }
                    for i in 0..subs {
                        let n = r.u16be()? as usize;
                        r.u16be()?;
                        let data = r.take(n)?;
                        match (service, i, data) {
                            (1, 1, &[0xfa, 0xff]) => got.external = true,
                            (2, 1, &[v]) => got.enc = v,
                            (3, 1, &[v]) => got.sum = v,
                            (3, 2, &[a, b]) => got.bits = u16::from_be_bytes([a, b]) as usize,
                            (3, 4, d) => got.generator = d.to_vec(),
                            (3, 5, d) => got.prime = d.to_vec(),
                            (3, 6, d) => got.public = d.to_vec(),
                            (3, 7, d) => got.iv = d.to_vec(),
                            _ => {}
                        }
                    }
                }
                Ok(got)
            })
            .await?;
        if let Some(code) = reply.refused {
            return Err(ano_refused(code));
        }
        if reply.external != kerberos {
            return Err(Error::Auth(if kerberos {
                "the server does not take Kerberos logons (SQLNET.AUTHENTICATION_SERVICES)"
            } else {
                "the server asks for external authentication, which the driver does not offer"
            }));
        }
        let required = |level: NativeSecurity, on: bool, what: &'static str| {
            if level == NativeSecurity::Required && !on { Err(Error::Auth(what)) } else { Ok(()) }
        };
        required(enc, reply.enc != 0, "native network encryption is required, and the server turned it off")?;
        required(sum, reply.sum != 0, "native data integrity is required, and the server turned it off")?;
        let secure = reply.enc != 0 || reply.sum != 0;
        if !secure && !kerberos {
            return Ok(());
        }
        let keys = if secure {
            if reply.public.is_empty() {
                return Err(Error::Protocol("native security without a key exchange"));
            }
            let bytes = reply.bits.div_ceil(8);
            Some(crate::ano::diffie_hellman(&reply.generator, &reply.prime, &reply.public, bytes)?)
        } else {
            None
        };
        // The client's public key, and the start of the Kerberos exchange.
        let public = keys.as_ref().map(|k| k.0.as_slice()).unwrap_or_default();
        let io = &mut self.io;
        io.begin();
        let o = &mut io.wbuf;
        be32(o, ANO_MAGIC);
        let pk = if secure { 12 + public.len() } else { 0 };
        be16(o, (13 + pk + if kerberos { 37 } else { 0 }) as u16);
        be32(o, ANO_VERSION);
        be16(o, u16::from(secure) + u16::from(kerberos));
        o.push(0);
        if secure {
            ano_header(o, 3, 1);
            ano_sub(o, 1, public);
        }
        if kerberos {
            ano_header(o, 1, 4);
            ano_sub(o, 5, &ANO_VERSION.to_be_bytes());
            ano_sub(o, 4, &9u32.to_be_bytes());
            ano_sub(o, 4, &2u32.to_be_bytes());
            ano_sub(o, 2, &[1]);
        }
        io.send().await?;
        if kerberos {
            self.kerberos_logon().await?;
        }
        if let Some((_, shared)) = keys {
            self.io.sec = crate::ano::Security::new(reply.enc, reply.sum, &shared, &reply.iv)?.map(Box::new);
        }
        Ok(())
    }

    /// The Kerberos exchange of the advanced negotiation: the server names
    /// its service and host, the client sends its ticket (a GSSAPI token)
    /// and reads the server's answer.
    #[cfg(feature = "gssapi")]
    async fn kerberos_logon(&mut self) -> Result<()> {
        let io = &mut self.io;
        io.start_reply();
        let (service, host) = io
            .parse(false, |r| {
                if let Some(code) = ano_reply_headers(r)? {
                    return Ok(Err(code));
                }
                let a = ano_string(r)?.to_vec();
                let b = ano_string(r)?.to_vec();
                Ok(Ok((a, b)))
            })
            .await?
            .map_err(ano_refused)?;
        let (service, host) = (String::from_utf8_lossy(&service), String::from_utf8_lossy(&host));
        if service.is_empty() || host.is_empty() {
            return Err(Error::Protocol("the server named no Kerberos service"));
        }
        let target = dbio_core::gss::principal(&service, &host, None);
        let (mut ctx, ticket) = dbio_core::gss::Client::new(&target, None, dbio_core::gss::Options::default())
            .map_err(|e| Error::Kerberos(e.to_string().into()))?;
        // Oracle's adapter calls krb5 directly: it takes the bare AP-REQ,
        // not the GSS token around it, and answers with a bare AP-REP.
        let ticket = gss_inner(&ticket, 1).ok_or(Error::Protocol("an unexpected Kerberos token"))?;
        let addr = [127u8, 0, 0, 1];
        let io = &mut self.io;
        io.begin();
        let o = &mut io.wbuf;
        be32(o, ANO_MAGIC);
        be16(o, (43 + addr.len() + ticket.len()) as u16);
        be32(o, ANO_VERSION);
        be16(o, 1);
        o.push(0);
        ano_header(o, 1, 4);
        ano_sub(o, 3, &2u16.to_be_bytes());
        ano_sub(o, 4, &(addr.len() as u32).to_be_bytes());
        ano_sub(o, 1, &addr);
        ano_sub(o, 1, ticket);
        io.send().await?;
        io.start_reply();
        let answer = io
            .parse(false, |r| {
                if let Some(code) = ano_reply_headers(r)? {
                    return Ok(Err(code));
                }
                let n = r.u16be()? as usize;
                r.u16be()?;
                r.skip(n)?;
                let n = r.u16be()? as usize;
                r.u16be()?;
                Ok(Ok(r.take(n)?.to_vec()))
            })
            .await?
            .map_err(ano_refused)?;
        // With mutual authentication the server proves itself in an AP-REP;
        // wrapped back into a GSS token, the context checks it.
        if answer.first() == Some(&0x6f) && !ctx.is_complete() {
            ctx.step(&gss_wrap(&answer, 2)).map_err(|e| Error::Kerberos(e.to_string().into()))?;
        }
        let io = &mut self.io;
        io.begin();
        let o = &mut io.wbuf;
        be32(o, ANO_MAGIC);
        be16(o, 25);
        be32(o, ANO_VERSION);
        be16(o, 1);
        o.push(0);
        ano_header(o, 1, 1);
        ano_sub(o, 1, &[]);
        io.send().await
    }

    #[cfg(not(feature = "gssapi"))]
    #[allow(clippy::unused_async)]
    async fn kerberos_logon(&mut self) -> Result<()> {
        Err(Error::Kerberos("Kerberos needs the gssapi feature".into()))
    }

    /// The protocol negotiation: the server's character sets and
    /// capabilities.
    pub(crate) async fn protocol(&mut self) -> Result<()> {
        let io = &mut self.io;
        io.begin();
        io.wbuf.extend_from_slice(&[MSG_PROTOCOL, 6, 0]);
        io.wbuf.extend_from_slice(b"dbio\0");
        io.send().await?;
        io.start_reply();
        let caps = &mut self.caps;
        io.parse(false, |r| {
            if r.u8()? != MSG_PROTOCOL {
                return Err(Stop::Bad("an unexpected reply to the protocol negotiation"));
            }
            if r.u8()? < 6 {
                return Err(Stop::Bad("a protocol version older than Oracle 8.1"));
            }
            r.u8()?;
            // The server's banner, NUL-terminated.
            for _ in 0..50 {
                if r.u8()? == 0 {
                    break;
                }
            }
            let cs = r.take(2)?;
            caps.charset = u16::from_le_bytes([cs.first().copied().unwrap_or(0), cs.get(1).copied().unwrap_or(0)]);
            caps.flags = r.u8()?;
            let n = r.take(2)?;
            let elems = u16::from_le_bytes([n.first().copied().unwrap_or(0), n.get(1).copied().unwrap_or(0)]) as usize;
            r.skip(elems * 5)?;
            let size = r.u16be()? as usize;
            let fdo = r.take(size)?;
            let (Some(&a), Some(&b)) = (fdo.get(5), fdo.get(6)) else {
                return Err(Stop::Bad("a protocol negotiation too short"));
            };
            let at = 6 + a as usize + b as usize;
            let Some(&[n0, n1]) = fdo.get(at + 3..at + 5) else {
                return Err(Stop::Bad("a protocol negotiation too short"));
            };
            caps.ncharset = u16::from_be_bytes([n0, n1]);
            let n = r.u8()? as usize;
            let compile = r.take(n)?;
            let n = r.u8()? as usize;
            let runtime = r.take(n)?;
            if compile.len() < 8 {
                return Err(Stop::Bad("compile-time capabilities too short"));
            }
            caps.compile.clear();
            caps.compile.extend_from_slice(compile);
            caps.runtime.clear();
            caps.runtime.extend_from_slice(runtime);
            Ok(())
        })
        .await?;
        let caps = &mut self.caps;
        let c = |i: usize| caps.compile.get(i).copied().unwrap_or(0);
        caps.eos = c(15) & 1 != 0;
        caps.fsap = c(16) & 1 != 0;
        caps.big_chunks = c(37) & 32 != 0;
        caps.flags |= 2;
        caps.max_varchar = if caps.runtime.get(6).is_some_and(|&v| v & 4 != 0) { 32767 } else { 4000 };
        Ok(())
    }

    /// The data type negotiation, which settles the TTC version.
    pub(crate) async fn data_types(&mut self) -> Result<()> {
        let mut compile: [u8; 45] = [
            6, 1, 0, 0, 106, 1, 1, 16, 1, 1, 1, 1, 1, 1, 0, 41, 144, 3, 7, 3, 0, 1, 0, 235, 1, 0, 5, 1, 0, 0, 0, 24, 0,
            0, 7, 32, 2, 58, 0, 0, 5, 0, 0, 0, 8,
        ];
        let mut runtime: [u8; 7] = [2, 1, 0, 0, 0, 0, 0];
        let caps = &self.caps;
        let sc = |i: usize| caps.compile.get(i).copied().unwrap_or(0);
        if sc(27) == 0 {
            compile[27] = 0;
        }
        if sc(7) < 7 {
            compile[36] = 0;
        }
        if caps.runtime.get(1).is_none_or(|&v| v & 1 != 1) {
            runtime[1] = 0;
        }
        if let Some(&v) = caps.runtime.get(6) {
            runtime[6] |= v & 6;
        }
        if sc(37) & 2 != 2 {
            compile[37] = 0;
            compile[1] = 0;
        }
        let reps = match sc(7) {
            8.. => &TYPE_REPS[..],
            7 => TYPE_REPS.get(..TYPE_REPS_1200).unwrap_or_default(),
            _ => TYPE_REPS.get(..TYPE_REPS_1100).unwrap_or_default(),
        };
        let wide = compile[27] != 0;
        let io = &mut self.io;
        io.begin();
        let o = &mut io.wbuf;
        o.push(MSG_DATA_TYPES);
        o.extend_from_slice(&caps.charset.to_le_bytes());
        o.extend_from_slice(&caps.charset.to_le_bytes());
        o.push(caps.flags);
        o.push(compile.len() as u8);
        o.extend_from_slice(&compile);
        o.push(runtime.len() as u8);
        o.extend_from_slice(&runtime);
        if runtime[1] & 1 == 1 {
            // The client's time zone: UTC.
            o.extend_from_slice(&[128, 0, 0, 0, 60, 60, 60, 128, 0, 0, 0]);
            if compile[37] & 2 == 2 {
                be32(o, CLIENT_TZ_VERSION);
            }
        }
        o.extend_from_slice(&caps.ncharset.to_le_bytes());
        let put = |o: &mut Vec<u8>, v: u16| {
            if wide {
                be16(o, v);
            } else {
                o.push(v as u8);
            }
        };
        for &(dty, ndty, rep) in reps {
            put(o, dty);
            put(o, ndty);
            if ndty != 0 {
                put(o, rep);
                put(o, 0);
            }
        }
        put(o, 0);
        io.send().await?;
        io.start_reply();
        let tz = runtime[1] == 1;
        let tz_version = compile[37] & 2 == 2;
        let server_tz = io
            .parse(false, |r| {
                if r.u8()? != MSG_DATA_TYPES {
                    return Err(Stop::Bad("an unexpected reply to the data type negotiation"));
                }
                let mut server_tz = 0;
                if tz {
                    r.skip(11)?;
                    if tz_version {
                        server_tz = r.u32be()?;
                    }
                }
                // The server's own list, which ends with a zero type.
                let mut level = 0;
                loop {
                    let v = if wide { r.u16be()? } else { r.u8()? as u16 };
                    match (v, level) {
                        (0, 0) => return Ok(server_tz),
                        (0, 1) | (_, 3) => level = 0,
                        _ => level += 1,
                    }
                }
            })
            .await?;
        self.caps.ttc = compile[7].min(sc_of(&self.caps.compile, 7));
        // A server on another time zone file than the client's takes zoned
        // timestamps in local time.
        self.caps.tz_local = server_tz != 0 && server_tz != CLIENT_TZ_VERSION;
        Ok(())
    }
}

fn sc_of(caps: &[u8], i: usize) -> u8 {
    caps.get(i).copied().unwrap_or(0)
}

/// Turns a REFUSE into an error with the code its description carries.
fn refused(b: &[u8]) -> Error {
    let msg = match b.get(2..4) {
        Some(&[a, c]) => {
            let n = u16::from_be_bytes([a, c]) as usize;
            b.get(4..4 + n).map(|m| String::from_utf8_lossy(m).into_owned()).unwrap_or_default()
        }
        _ => String::new(),
    };
    let code = msg
        .find("(ERR=")
        .and_then(|i| msg.get(i + 5..))
        .and_then(|rest| rest.split(')').next())
        .and_then(|n| n.parse().ok())
        .unwrap_or(12564);
    Error::Db(Box::new(DbError { code, message: format!("ORA-{code:05}: connection refused: {msg}"), position: 0 }))
}

/// Reads HOST and PORT from an address description.
pub(crate) fn parse_address(s: &str) -> Option<Redirect> {
    let get = |key: &str| -> Option<&str> {
        let upper = s.to_ascii_uppercase();
        let i = upper.find(&format!("({key}"))?;
        let rest = s.get(i + 1 + key.len()..)?;
        let j = rest.find('=')?;
        let k = rest.find(')')?;
        if k < j {
            return None;
        }
        rest.get(j + 1..k).map(str::trim)
    };
    let host = get("HOST")?;
    if host.is_empty() {
        return None;
    }
    let port = get("PORT").and_then(|p| p.parse().ok()).unwrap_or(1521);
    Some(Redirect { host: host.into(), port })
}

/// What the server answered the advanced negotiation with.
#[derive(Default)]
struct AnoReply {
    refused: Option<u32>,
    external: bool,
    enc: u8,
    sum: u8,
    bits: usize,
    generator: Vec<u8>,
    prime: Vec<u8>,
    public: Vec<u8>,
    iv: Vec<u8>,
}

/// A service's header in the advanced negotiation.
fn ano_header(o: &mut Vec<u8>, service: u16, subs: u16) {
    be16(o, service);
    be16(o, subs);
    be32(o, 0);
}

/// One of a service's values: its length, its type, the bytes.
fn ano_sub(o: &mut Vec<u8>, typ: u16, data: &[u8]) {
    be16(o, data.len() as u16);
    be16(o, typ);
    o.extend_from_slice(data);
}

/// The header of an advanced negotiation reply and its services': the
/// first error code a service reports, if any.
#[cfg_attr(not(feature = "gssapi"), allow(dead_code))]
fn ano_reply_headers(r: &mut Rd<'_>) -> Parse<Option<u32>> {
    if r.u32be()? != ANO_MAGIC {
        return Err(Stop::Bad("a bad advanced negotiation reply"));
    }
    r.skip(6)?;
    let count = r.u16be()?;
    r.u8()?;
    let mut refused = None;
    for _ in 0..count {
        r.skip(4)?;
        let code = r.u32be()?;
        if code != 0 && refused.is_none() {
            refused = Some(code);
        }
    }
    Ok(refused)
}

/// A string value of the advanced negotiation.
#[cfg_attr(not(feature = "gssapi"), allow(dead_code))]
fn ano_string<'a>(r: &mut Rd<'a>) -> Parse<&'a [u8]> {
    let n = r.u16be()? as usize;
    if r.u16be()? != 0 {
        return Err(Stop::Bad("an advanced negotiation value that is not a string"));
    }
    r.take(n)
}

/// The error a service of the advanced negotiation refused with.
#[cold]
fn ano_refused(code: u32) -> Error {
    Error::Db(Box::new(DbError { code, message: "advanced networking negotiation refused".into(), position: 0 }))
}

/// The Kerberos v5 mechanism's object identifier, 1.2.840.113554.1.2.2,
/// with its DER tag and length.
#[cfg(any(feature = "gssapi", test))]
const KRB5_OID: [u8; 11] = [0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x02];

/// The Kerberos message inside a GSS token (RFC 1964 section 1.1): the
/// framing is `0x60`, a DER length, the mechanism OID and a two-byte token
/// id. `None` if the token is not a Kerberos one of that id.
#[cfg(any(feature = "gssapi", test))]
fn gss_inner(token: &[u8], id: u8) -> Option<&[u8]> {
    let (&tag, rest) = token.split_first()?;
    if tag != 0x60 {
        return None;
    }
    let (&n, rest) = rest.split_first()?;
    let (len, rest) = match n {
        0..=0x7f => (n as usize, rest),
        0x81..=0x84 => {
            let k = (n & 0x7f) as usize;
            let (b, rest) = rest.split_at_checked(k)?;
            (b.iter().fold(0usize, |a, &x| a << 8 | x as usize), rest)
        }
        _ => return None,
    };
    let body = rest.get(..len)?;
    let body = body.strip_prefix(&KRB5_OID[..])?;
    body.strip_prefix(&[id, 0][..])
}

/// `inner` framed as a GSS token of the given id: the inverse of
/// [`gss_inner`].
#[cfg(any(feature = "gssapi", test))]
fn gss_wrap(inner: &[u8], id: u8) -> Vec<u8> {
    let len = KRB5_OID.len() + 2 + inner.len();
    let mut t = Vec::with_capacity(len + 6);
    t.push(0x60);
    if len < 0x80 {
        t.push(len as u8);
    } else {
        let b = (len as u32).to_be_bytes();
        let skip = b.iter().take_while(|&&x| x == 0).count();
        let b = b.get(skip..).unwrap_or(&[]);
        t.push(0x80 | b.len() as u8);
        t.extend_from_slice(b);
    }
    t.extend_from_slice(&KRB5_OID);
    t.extend_from_slice(&[id, 0]);
    t.extend_from_slice(inner);
    t
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gss_framing() {
        for n in [0usize, 5, 120, 200, 70_000] {
            let inner: Vec<u8> = (0..n).map(|i| i as u8).collect();
            let t = gss_wrap(&inner, 1);
            assert_eq!(gss_inner(&t, 1), Some(&inner[..]));
            assert_eq!(gss_inner(&t, 2), None);
            for cut in 0..t.len().min(20) {
                assert!(gss_inner(t.get(..cut).unwrap(), 1).is_none());
            }
        }
        assert!(gss_inner(&[0x6e, 1, 2], 1).is_none());
        assert!(gss_inner(&[0x60, 0x85, 0, 0, 0, 0, 1], 1).is_none());
    }

    #[test]
    fn addresses() {
        let r = parse_address("(ADDRESS=(PROTOCOL=tcp)(HOST=db2.example)(PORT=1530))").unwrap();
        assert_eq!((r.host.as_str(), r.port), ("db2.example", 1530));
        let r = parse_address("(address=(host=h))").unwrap();
        assert_eq!((r.host.as_str(), r.port), ("h", 1521));
        assert!(parse_address("(ADDRESS=(PORT=1))").is_none());
        assert!(parse_address("garbage").is_none());
    }

    #[test]
    fn refusals() {
        let msg = b"(DESCRIPTION=(ERR=12514)(VSNNUM=0))";
        let mut b = vec![0, 0];
        b.extend_from_slice(&(msg.len() as u16).to_be_bytes());
        b.extend_from_slice(msg);
        assert_eq!(refused(&b).code(), Some(12514));
        assert_eq!(refused(&[]).code(), Some(12564));
    }

    #[test]
    fn header_room() {
        assert_eq!(crate::io::HDR, 10);
    }
}
