use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

use crate::TicketSignInfo;

use openssl::sign::Signer;

use tracing::error;

enum TicketData {
	Empty(),
	U32(u32),
	U64(u64),
	Time(u64),
	Binary(Vec<u8>),
	BString(Vec<u8>),
	Blob(u8, Vec<TicketData>),
	// Section 0x30NN whose payload is raw bytes, not items (4.0: date of birth, entitlement list, cookie)
	Section(u8, Vec<u8>),
}

impl TicketData {
	fn id(&self) -> u16 {
		match self {
			TicketData::Empty() => 0,
			TicketData::U32(_) => 1,
			TicketData::U64(_) => 2,
			TicketData::BString(_) => 4,
			TicketData::Time(_) => 7,
			TicketData::Binary(_) => 8,
			TicketData::Blob(id, _) | TicketData::Section(id, _) => 0x3000 | (*id as u16),
		}
	}

	// In 4.0 the body (0x3000) and the entitlement list (0x3010) carry a u32 length (6-byte header) instead of a u16 length.
	// The root item, written by generate_blob, does the same. In 2.1 every item has the 4-byte header.
	fn is_long(&self, version: TicketVersion) -> bool {
		version == TicketVersion::V40 && matches!(self.id(), 0x3000 | 0x3010)
	}

	fn header_len(&self, version: TicketVersion) -> u32 {
		if self.is_long(version) {
			6
		} else {
			4
		}
	}

	// Length of the payload (what the header's length field holds)
	fn len(&self, version: TicketVersion) -> u32 {
		match self {
			TicketData::Empty() => 0,
			TicketData::U32(_) => 4,
			TicketData::U64(_) => 8,
			TicketData::BString(string_data) => string_data.len() as u32,
			TicketData::Time(_) => 8,
			TicketData::Binary(binary_data) | TicketData::Section(_, binary_data) => binary_data.len() as u32,
			TicketData::Blob(_, sdata) => sdata.iter().map(|x| x.wire_len(version)).sum(),
		}
	}

	// Bytes taken in the ticket: the header plus the payload
	fn wire_len(&self, version: TicketVersion) -> u32 {
		self.header_len(version) + self.len(version)
	}

	pub fn write(&self, dest: &mut Vec<u8>, version: TicketVersion) {
		dest.extend(&self.id().to_be_bytes());
		if self.is_long(version) {
			dest.extend(&self.len(version).to_be_bytes());
		} else {
			dest.extend(&(self.len(version) as u16).to_be_bytes());
		}
		match self {
			TicketData::Empty() => {}
			TicketData::U32(value) => dest.extend(&value.to_be_bytes()),
			TicketData::U64(value) => dest.extend(&value.to_be_bytes()),
			TicketData::BString(string_data) => dest.extend(string_data),
			TicketData::Time(time) => dest.extend(&time.to_be_bytes()),
			TicketData::Binary(binary_data) | TicketData::Section(_, binary_data) => dest.extend(binary_data),
			TicketData::Blob(_, sdata) => {
				for sub in sdata {
					sub.write(dest, version);
				}
			}
		}
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TicketVersion {
	// Ticket 2.1, what RPCN has always issued
	V21,
	// Experimental PS Vita ticket 4.0
	V40,
}

pub struct Ticket {
	data: Vec<TicketData>,
	version: TicketVersion,
}

static TICKET_ID_DISPENSER: AtomicU64 = AtomicU64::new(1);

// TODO: get saved value from DB or 1 to initialze dispenser (to ensure continuity after restart)
// impl Server {
// 	pub fn initialize_ticket_dispenser() -> Result<(), String> {
// 		Ok(())
// 	}
// }

impl Ticket {
	fn sign_ticket(user_blob: &TicketData, sign_info: &Option<TicketSignInfo>, version: TicketVersion) -> TicketData {
		let signature = TicketData::Blob(2, vec![TicketData::Binary(vec![0, 0, 0, 0]), TicketData::Binary([0; 56].to_vec())]);

		if sign_info.is_none() {
			return signature;
		}

		let sign_info = sign_info.as_ref().unwrap();

		let signer = Signer::new(sign_info.digest, &sign_info.key);
		if let Err(e) = signer {
			error!("Failed to create Signer for ticket data: {}", e);
			return signature;
		}
		let mut signer = signer.unwrap();

		let signature_size = signer.len();
		if let Err(e) = signature_size {
			error!("Failed to get signature size: {}", e);
			return signature;
		}
		let signature_size = signature_size.unwrap();

		let mut vec_sign = vec![0; signature_size];

		let mut user_rawdata = Vec::new();
		user_blob.write(&mut user_rawdata, version);

		let sign_res = signer.sign_oneshot(&mut vec_sign, &user_rawdata);
		if let Err(e) = sign_res {
			error!("Failed to sign ticket data: {}", e);
			return signature;
		}
		let sign_res = sign_res.unwrap();
		vec_sign.resize(sign_res, 0);

		TicketData::Blob(2, vec![TicketData::Binary(vec![b'R', b'P', b'C', b'N']), TicketData::Binary(vec_sign)])
	}

	pub fn new(user_id: u64, npid: &str, service_id: &str, cookie: Vec<u8>, sign_info: &Option<TicketSignInfo>, version: TicketVersion) -> Ticket {
		let ticket_id = TICKET_ID_DISPENSER.fetch_add(1, Ordering::SeqCst);
		let issued_date: u64 = (SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis() as u64) - (60 * 1000);

		Ticket::build(ticket_id, issued_date, user_id, npid, service_id, cookie, sign_info, version)
	}

	#[allow(clippy::too_many_arguments)]
	fn build(ticket_id: u64, issued_date: u64, user_id: u64, npid: &str, service_id: &str, cookie: Vec<u8>, sign_info: &Option<TicketSignInfo>, version: TicketVersion) -> Ticket {
		let serial_str = format!("{}", ticket_id);
		let mut serial_vec = serial_str.as_bytes().to_vec();
		serial_vec.resize(0x14, 0);

		// used to be 0x33333333 but some games actually check this value(Tony Hawk: SHRED)
		// 0x100 is supposed to be the release network, other known values are 8 and 1(test and dev networks?)
		let issuer_id: u32 = 0x100;
		let expire_date = issued_date + (60 * 1000 * 15);

		let mut online_id = npid.as_bytes().to_vec();
		online_id.resize(0x20, 0);

		let mut service_id: Vec<u8> = service_id.as_bytes().to_vec();
		service_id.resize(0x18, 0);

		let common_fields = vec![
			TicketData::Binary(serial_vec),
			TicketData::U32(issuer_id),
			TicketData::Time(issued_date),
			TicketData::Time(expire_date),
			TicketData::U64(user_id),
			TicketData::BString(online_id),
			TicketData::Binary(vec![b'b', b'r', 0, 0]),  // region (yes you're going to brazil)
			TicketData::BString(vec![b'u', b'n', 0, 0]), // domain
			TicketData::Binary(service_id),
		];

		let user_data = match version {
			TicketVersion::V21 => Ticket::body_v21(common_fields, cookie),
			TicketVersion::V40 => Ticket::body_v40(common_fields, cookie),
		};

		let user_blob = TicketData::Blob(0, user_data);
		let signature = Ticket::sign_ticket(&user_blob, sign_info, version);

		Ticket {
			data: vec![user_blob, signature],
			version,
		}
	}

	fn body_v21(mut fields: Vec<TicketData>, cookie: Vec<u8>) -> Vec<TicketData> {
		fields.push(TicketData::U32(0)); // status

		if !cookie.is_empty() {
			fields.push(TicketData::Binary(cookie));
		}

		fields.push(TicketData::Empty());
		fields.push(TicketData::Empty());
		fields
	}

	// The 4.0 layout matches the PS Vita system library's ticket parser. After the fields shared with 2.1 come the date of birth
	// (0x3011), the status item (age in the top byte), the entitlement list (0x3010, empty) and, if the client sent one, the
	// cookie (0x3012), all inside the signed body. RPCN has no date of birth or age data, so none is claimed: all of them are 0.
	fn body_v40(fields: Vec<TicketData>, cookie: Vec<u8>) -> Vec<TicketData> {
		let mut body = fields;
		// section 0x3011 (date of birth): u16 year, u8 month, u8 day, 0 = unknown
		body.push(TicketData::Section(0x11, vec![0; 4]));
		// status item: age << 24 | status flags
		body.push(TicketData::U32(0));
		// section 0x3010 (entitlement list), empty
		body.push(TicketData::Section(0x10, Vec::new()));
		// section 0x3012 (cookie), raw bytes
		if !cookie.is_empty() {
			body.push(TicketData::Section(0x12, cookie));
		}
		body
	}

	pub fn generate_blob(&self) -> Vec<u8> {
		let mut ticket_blob: Vec<u8> = Vec::new();

		let size: u32 = self.data.iter().map(|x| x.wire_len(self.version)).sum::<u32>();
		match self.version {
			TicketVersion::V21 => {
				// Version
				ticket_blob.extend(&(0x21010000u32).to_be_bytes());
			}
			TicketVersion::V40 => {
				// u16 version, u16 padding, u16 root item tag 0; the root length that follows is a u32 in 4.0
				ticket_blob.extend(&(0x4000u16).to_be_bytes());
				ticket_blob.extend(&(0u32).to_be_bytes());
			}
		}
		ticket_blob.extend(&size.to_be_bytes());

		for data in &self.data {
			data.write(&mut ticket_blob, self.version);
		}

		ticket_blob
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use openssl::ec::{EcGroup, EcKey};
	use openssl::hash::MessageDigest;
	use openssl::nid::Nid;
	use openssl::pkey::PKey;
	use openssl::sign::Verifier;

	const NPID: &str = "tester";
	const SERVICE_ID: &str = "UP9000-PCSA00015_00";
	const ISSUED: u64 = 1_700_000_000_000;

	fn unhex(s: &str) -> Vec<u8> {
		(0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
	}

	fn build(version: TicketVersion, cookie: Vec<u8>, sign_info: &Option<TicketSignInfo>) -> Vec<u8> {
		Ticket::build(1234567, ISSUED, 42, NPID, SERVICE_ID, cookie, sign_info, version).generate_blob()
	}

	fn sign_info() -> (TicketSignInfo, PKey<openssl::pkey::Public>) {
		let group = EcGroup::from_curve_name(Nid::SECP224K1).unwrap();
		let ec = EcKey::generate(&group).unwrap();
		let public = EcKey::from_public_key(&group, ec.public_key()).unwrap();
		(
			TicketSignInfo {
				digest: MessageDigest::sha224(),
				key: PKey::from_ec_key(ec).unwrap(),
			},
			PKey::from_ec_key(public).unwrap(),
		)
	}

	// 2.1 tickets (serial 1234567, issued ISSUED) produced by the code before the 4.0 change, from commit 7a3c3c4 with only the
	// serial and the clock pinned
	#[test]
	fn ticket_21_identical_to_previous_code() {
		let no_cookie = "21010000000000f0300000a40008001431323334353637000000000000000000000000000001000400000100000700080000018bcfe56800000700080000018bcff323a000020008000000000000002a000400207465737465720000000000000000000000000000000000000000000000000000000800046272000000040004756e0000000800185550393030302d5043534130303031355f3030000000000000010004000000000000000000000000300200440008000400000000000800380000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000";
		let with_cookie = "21010000000000f9300000ad0008001431323334353637000000000000000000000000000001000400000100000700080000018bcfe56800000700080000018bcff323a000020008000000000000002a000400207465737465720000000000000000000000000000000000000000000000000000000800046272000000040004756e0000000800185550393030302d5043534130303031355f3030000000000000010004000000000008000501020304050000000000000000300200440008000400000000000800380000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000";
		assert_eq!(build(TicketVersion::V21, Vec::new(), &None), unhex(no_cookie));
		assert_eq!(build(TicketVersion::V21, vec![1, 2, 3, 4, 5], &None), unhex(with_cookie));
	}

	fn tag_len(b: &[u8], at: usize) -> (u16, usize) {
		(u16::from_be_bytes([b[at], b[at + 1]]), u16::from_be_bytes([b[at + 2], b[at + 3]]) as usize)
	}

	// 4.0 tickets with the same pinned inputs (serial 1234567, issued ISSUED, unsigned footer) as built by tools/client/ticket.py's
	// helpers in the layout of its v40_rpcn / v40_rpcn_cookie vectors (age 0, DOB 0, empty entitlement list, cookie after it).
	const V40_NO_COOKIE: &str = "400000000000000000f83000000000aa0008001431323334353637000000000000000000000000000001000400000100000700080000018bcfe56800000700080000018bcff323a000020008000000000000002a000400207465737465720000000000000000000000000000000000000000000000000000000800046272000000040004756e0000000800185550393030302d5043534130303031355f3030000000000030110004000000000001000400000000301000000000300200440008000400000000000800380000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000";
	const V40_COOKIE: &str = "400000000000000001013000000000b30008001431323334353637000000000000000000000000000001000400000100000700080000018bcfe56800000700080000018bcff323a000020008000000000000002a000400207465737465720000000000000000000000000000000000000000000000000000000800046272000000040004756e0000000800185550393030302d5043534130303031355f3030000000000030110004000000000001000400000000301000000000301200050102030405300200440008000400000000000800380000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000";

	#[test]
	fn ticket_40_identical_to_reference_layout() {
		assert_eq!(build(TicketVersion::V40, Vec::new(), &None), unhex(V40_NO_COOKIE));
		assert_eq!(build(TicketVersion::V40, vec![1, 2, 3, 4, 5], &None), unhex(V40_COOKIE));
	}

	#[test]
	fn ticket_40_structure() {
		let blob = build(TicketVersion::V40, Vec::new(), &None);
		// version, padding, root tag 0 with a u32 length
		assert_eq!(&blob[0..6], &[0x40, 0, 0, 0, 0, 0]);
		assert_eq!(u32::from_be_bytes(blob[6..10].try_into().unwrap()) as usize + 10, blob.len());

		// body: tag 0x3000 with a u32 length (6-byte header), no leading u16
		assert_eq!(&blob[10..12], &[0x30, 0]);
		let body_len = u32::from_be_bytes(blob[12..16].try_into().unwrap()) as usize;
		let body = &blob[16..16 + body_len];
		let foot = 16 + body_len;
		let (ftag, flen) = tag_len(&blob, foot);
		assert_eq!(ftag, 0x3002);
		assert_eq!(foot + 4 + flen, blob.len());

		// the serial field (tag 8, 0x14 bytes) comes first
		assert_eq!(tag_len(body, 0), (8, 0x14));
		// the fields shared with 2.1 are 4+0x14, 4+4, 2x(4+8), 4+8, 4+0x20, 4+4, 4+4, 4+0x18 bytes long
		let dob_at = (4 + 0x14) + (4 + 4) + 2 * (4 + 8) + (4 + 8) + (4 + 0x20) + (4 + 4) + (4 + 4) + (4 + 0x18);
		// section 0x3011 (date of birth 0), status item (tag 1, u32 0), empty entitlement list 0x3010 with a u32 length
		assert_eq!(&body[dob_at..], &[0x30, 0x11, 0, 4, 0, 0, 0, 0, 0, 1, 0, 4, 0, 0, 0, 0, 0x30, 0x10, 0, 0, 0, 0]);
	}

	#[test]
	fn ticket_40_cookie_after_entitlement_list() {
		let blob = build(TicketVersion::V40, vec![1, 2, 3, 4, 5], &None);
		let body_len = u32::from_be_bytes(blob[12..16].try_into().unwrap()) as usize;
		let body = &blob[16..16 + body_len];
		assert_eq!(&body[body.len() - 15..], &[0x30, 0x10, 0, 0, 0, 0, 0x30, 0x12, 0, 5, 1, 2, 3, 4, 5]);
	}

	fn check_signature(version: TicketVersion, cookie: Vec<u8>, public: &PKey<openssl::pkey::Public>, info: &Option<TicketSignInfo>) {
		let blob = build(version, cookie, info);
		let start = match version {
			TicketVersion::V21 => 8,
			TicketVersion::V40 => 10,
		};
		// 2.1: u16 length, 4.0: u32 length
		let (header_len, body_len) = match version {
			TicketVersion::V21 => (4, tag_len(&blob, start).1),
			TicketVersion::V40 => (6, u32::from_be_bytes(blob[start + 2..start + 6].try_into().unwrap()) as usize),
		};
		assert_eq!(tag_len(&blob, start).0, 0x3000);
		// the signed bytes are the 0x3000 item including its header (4 bytes in 2.1, 6 in 4.0)
		let signed = &blob[start..start + header_len + body_len];
		let foot = start + header_len + body_len;
		let (ftag, flen) = tag_len(&blob, foot);
		assert_eq!(ftag, 0x3002);
		assert_eq!(foot + 4 + flen, blob.len());
		// footer: Binary "RPCN" ident, Binary signature
		assert_eq!(&blob[foot + 4..foot + 12], &[0, 8, 0, 4, b'R', b'P', b'C', b'N']);
		let (stag, slen) = tag_len(&blob, foot + 12);
		assert_eq!(stag, 8);
		let signature = &blob[foot + 16..foot + 16 + slen];
		assert_eq!(foot + 16 + slen, blob.len());

		let mut verifier = Verifier::new(MessageDigest::sha224(), public).unwrap();
		assert!(verifier.verify_oneshot(signature, signed).unwrap());

		// one flipped body byte must not verify
		let mut tampered = signed.to_vec();
		tampered[20] ^= 1;
		let mut verifier = Verifier::new(MessageDigest::sha224(), public).unwrap();
		assert!(!verifier.verify_oneshot(signature, &tampered).unwrap());
	}

	#[test]
	fn ticket_signatures_verify() {
		let (info, public) = sign_info();
		let info = Some(info);
		check_signature(TicketVersion::V21, Vec::new(), &public, &info);
		check_signature(TicketVersion::V40, Vec::new(), &public, &info);
		check_signature(TicketVersion::V40, vec![1, 2, 3, 4, 5], &public, &info);
	}
}
