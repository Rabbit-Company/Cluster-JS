import { ClusterError } from "./errors.ts";

/** The key pair and certificate a member proves itself with. Keep `privateKey` secret and never send it anywhere. */
export interface Identity {
	/** The self-signed certificate, as PEM. */
	certificate: string;
	/** The private key, as PKCS#8 PEM. */
	privateKey: string;
	/** The SHA-256 of the certificate, as base64url. This is what other members pin. */
	fingerprint: string;
}

const encoder = new TextEncoder();

function concat(parts: Uint8Array[]): Uint8Array {
	let length = 0;
	for (const part of parts) length += part.length;
	const out = new Uint8Array(length);
	let offset = 0;
	for (const part of parts) {
		out.set(part, offset);
		offset += part.length;
	}
	return out;
}

function der(tag: number, ...content: Uint8Array[]): Uint8Array {
	const body = concat(content);
	const length: number[] = [];
	if (body.length < 0x80) {
		length.push(body.length);
	} else {
		let rest = body.length;
		const bytes: number[] = [];
		while (rest > 0) {
			bytes.unshift(rest & 0xff);
			rest = Math.floor(rest / 256);
		}
		length.push(0x80 | bytes.length, ...bytes);
	}
	return concat([Uint8Array.of(tag, ...length), body]);
}

function derInteger(value: Uint8Array): Uint8Array {
	let start = 0;
	while (start < value.length - 1 && value[start] === 0) start += 1;
	const trimmed = value.subarray(start);
	return der(0x02, (trimmed[0] as number) & 0x80 ? concat([Uint8Array.of(0), trimmed]) : trimmed);
}

function derOid(dotted: string): Uint8Array {
	const parts = dotted.split(".").map(Number);
	const bytes: number[] = [(parts[0] as number) * 40 + (parts[1] as number)];
	for (const part of parts.slice(2)) {
		const group: number[] = [part & 0x7f];
		let rest = Math.floor(part / 128);
		while (rest > 0) {
			group.unshift((rest & 0x7f) | 0x80);
			rest = Math.floor(rest / 128);
		}
		bytes.push(...group);
	}
	return der(0x06, Uint8Array.from(bytes));
}

function derTime(date: Date): Uint8Array {
	const pad = (value: number): string => String(value).padStart(2, "0");
	const rest = `${pad(date.getUTCMonth() + 1)}${pad(date.getUTCDate())}${pad(date.getUTCHours())}${pad(date.getUTCMinutes())}${pad(date.getUTCSeconds())}Z`;
	const year = date.getUTCFullYear();
	if (year >= 1950 && year < 2050) return der(0x17, encoder.encode(`${pad(year % 100)}${rest}`));
	return der(0x18, encoder.encode(`${String(year).padStart(4, "0")}${rest}`));
}

/**
 * Encodes bytes as base64url without padding.
 *
 * @param bytes - The bytes to encode.
 * @returns The text.
 */
export function toBase64Url(bytes: Uint8Array): string {
	let binary = "";
	for (let offset = 0; offset < bytes.length; offset += 0x8000) binary += String.fromCharCode(...bytes.subarray(offset, offset + 0x8000));
	return btoa(binary).replaceAll("+", "-").replaceAll("/", "_").replaceAll("=", "");
}

/**
 * Decodes base64url text, with or without padding.
 *
 * @param text - The text to decode.
 * @returns The bytes, or `null` when the text is not base64url.
 */
export function fromBase64Url(text: string): Uint8Array | null {
	if (!/^[A-Za-z0-9_-]*={0,2}$/u.test(text)) return null;
	try {
		const binary = atob(text.replaceAll("-", "+").replaceAll("_", "/").replaceAll("=", ""));
		const bytes = new Uint8Array(binary.length);
		for (let index = 0; index < binary.length; index += 1) bytes[index] = binary.charCodeAt(index);
		return bytes;
	} catch {
		return null;
	}
}

function pem(label: string, bytes: Uint8Array): string {
	let binary = "";
	for (let offset = 0; offset < bytes.length; offset += 0x8000) binary += String.fromCharCode(...bytes.subarray(offset, offset + 0x8000));
	const lines = btoa(binary).match(/.{1,64}/gu) ?? [];
	return `-----BEGIN ${label}-----\n${lines.join("\n")}\n-----END ${label}-----\n`;
}

/**
 * Reads the DER bytes of the first certificate in a PEM text.
 *
 * @param certificate - The certificate as PEM.
 * @returns The DER bytes.
 * @throws {ClusterError} `invalid` when the text holds no certificate.
 */
export function certificateDer(certificate: string): Uint8Array {
	const match = /-----BEGIN CERTIFICATE-----([A-Za-z0-9+/=\s]+)-----END CERTIFICATE-----/u.exec(certificate);
	if (!match) throw new ClusterError("invalid", "The text holds no PEM certificate");
	try {
		const binary = atob((match[1] as string).replaceAll(/\s/gu, ""));
		const bytes = new Uint8Array(binary.length);
		for (let index = 0; index < binary.length; index += 1) bytes[index] = binary.charCodeAt(index);
		return bytes;
	} catch (cause) {
		throw new ClusterError("invalid", "The PEM certificate is not valid base64", { cause });
	}
}

/**
 * Computes the fingerprint other members pin a certificate by.
 *
 * @param certificate - The certificate as PEM or as DER bytes.
 * @returns The SHA-256 of the DER bytes, as base64url.
 */
export async function fingerprintOf(certificate: string | Uint8Array): Promise<string> {
	const bytes = typeof certificate === "string" ? certificateDer(certificate) : certificate;
	return toBase64Url(new Uint8Array(await crypto.subtle.digest("SHA-256", bytes as Uint8Array<ArrayBuffer>)));
}

/**
 * Tells whether a text has the shape of a fingerprint.
 *
 * @param value - The text to check.
 * @returns `true` for 43 base64url characters.
 */
export function isFingerprint(value: unknown): value is string {
	return typeof value === "string" && /^[A-Za-z0-9_-]{43}$/u.test(value);
}

/**
 * Creates a new identity for a member: a P-384 key and a self-signed certificate that never expires.
 * Members trust each other by fingerprint and nothing else, so the certificate needs no authority and no renewal.
 * Create it once and keep it with the member's data.
 *
 * @param name - The common name written into the certificate. It is only a label.
 * @returns The certificate, the private key and the fingerprint.
 */
export async function generateIdentity(name = "cluster member"): Promise<Identity> {
	const keys = await crypto.subtle.generateKey({ name: "ECDSA", namedCurve: "P-384" }, true, ["sign", "verify"]);
	const publicKey = new Uint8Array(await crypto.subtle.exportKey("spki", keys.publicKey));
	const privateKey = new Uint8Array(await crypto.subtle.exportKey("pkcs8", keys.privateKey));

	const serial = crypto.getRandomValues(new Uint8Array(16));
	serial[0] = ((serial[0] as number) & 0x7f) | 0x40;
	const algorithm = der(0x30, derOid("1.2.840.10045.4.3.3"));
	const subject = der(0x30, der(0x31, der(0x30, derOid("2.5.4.3"), der(0x0c, encoder.encode(name.slice(0, 64) || "cluster member")))));
	const validity = der(0x30, derTime(new Date(Date.now() - 86_400_000)), derTime(new Date(Date.UTC(9999, 11, 31, 23, 59, 59))));
	const constraints = der(0x30, derOid("2.5.29.19"), der(0x01, Uint8Array.of(0xff)), der(0x04, der(0x30)));
	const extensions = der(0xa3, der(0x30, constraints));
	const body = der(0x30, der(0xa0, derInteger(Uint8Array.of(2))), derInteger(serial), algorithm, subject, validity, subject, publicKey, extensions);

	const signature = new Uint8Array(await crypto.subtle.sign({ name: "ECDSA", hash: "SHA-384" }, keys.privateKey, body as Uint8Array<ArrayBuffer>));
	const half = signature.length / 2;
	const signatureDer = der(0x30, derInteger(signature.subarray(0, half)), derInteger(signature.subarray(half)));
	const certificate = der(0x30, body, algorithm, der(0x03, Uint8Array.of(0), signatureDer));

	return {
		certificate: pem("CERTIFICATE", certificate),
		privateKey: pem("PRIVATE KEY", privateKey),
		fingerprint: await fingerprintOf(certificate),
	};
}
