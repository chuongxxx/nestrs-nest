pub const fn HttpCode(status: u16) -> u16 {
    // This decorator records metadata. The response writer validates wire status codes.
    status
}
