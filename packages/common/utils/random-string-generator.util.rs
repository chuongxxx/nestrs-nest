pub fn randomStringGenerator() -> String {
    // Nest uses uid(21), whose output is lowercase hexadecimal.
    const ALPHABET: &[u8; 16] = b"0123456789abcdef";
    let mut random = [0u8; 21];
    getrandom::fill(&mut random).expect("operating system randomness unavailable");
    random
        .into_iter()
        .map(|byte| char::from(ALPHABET[usize::from(byte & 15)]))
        .collect()
}
