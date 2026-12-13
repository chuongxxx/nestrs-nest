pub const DEFAULT_PARTS_LIMIT: usize = 1000;
pub const DEFAULT_FIELD_NAME_LIMITS: (usize, usize) = (32, 1000);
pub mod multerExceptions {
    pub const LIMIT_PART_COUNT: &str = "Too many parts";
    pub const LIMIT_FILE_SIZE: &str = "File too large";
    pub const LIMIT_FILE_COUNT: &str = "Too many files";
    pub const LIMIT_FIELD_KEY: &str = "Field name too long";
    pub const LIMIT_FIELD_VALUE: &str = "Field value too long";
    pub const LIMIT_FIELD_COUNT: &str = "Too many fields";
    pub const LIMIT_UNEXPECTED_FILE: &str = "Unexpected file field";
    pub const MISSING_FIELD_NAME: &str = "Field name missing";
    pub const LIMIT_FIELD_NESTING: &str = "Field name nesting too deep";
    pub const LIMIT_FIELD_ARRAY_INDEX: &str = "Field name array index too large";
    pub const INVALID_FIELD_NAME: &str = "Invalid field name";
    pub fn message(code: &str) -> Option<&'static str> {
        match code {
            "LIMIT_PART_COUNT" => Some(LIMIT_PART_COUNT),
            "LIMIT_FILE_SIZE" => Some(LIMIT_FILE_SIZE),
            "LIMIT_FILE_COUNT" => Some(LIMIT_FILE_COUNT),
            "LIMIT_FIELD_KEY" => Some(LIMIT_FIELD_KEY),
            "LIMIT_FIELD_VALUE" => Some(LIMIT_FIELD_VALUE),
            "LIMIT_FIELD_COUNT" => Some(LIMIT_FIELD_COUNT),
            "LIMIT_UNEXPECTED_FILE" => Some(LIMIT_UNEXPECTED_FILE),
            "MISSING_FIELD_NAME" => Some(MISSING_FIELD_NAME),
            "LIMIT_FIELD_NESTING" => Some(LIMIT_FIELD_NESTING),
            "LIMIT_FIELD_ARRAY_INDEX" => Some(LIMIT_FIELD_ARRAY_INDEX),
            "INVALID_FIELD_NAME" => Some(INVALID_FIELD_NAME),
            _ => None,
        }
    }
}
pub mod busboyExceptions {
    pub const MULTIPART_BOUNDARY_NOT_FOUND: &str = "Multipart: Boundary not found";
    pub const MULTIPART_MALFORMED_PART_HEADER: &str = "Malformed part header";
    pub const MULTIPART_UNEXPECTED_END_OF_FORM: &str = "Unexpected end of form";
    pub const MULTIPART_UNEXPECTED_END_OF_FILE: &str = "Unexpected end of file";
    pub const UNSUPPORTED_CONTENT_TYPE: &str = "Unsupported content type";
    pub fn message(code: &str) -> Option<&'static str> {
        match code {
            "MULTIPART_BOUNDARY_NOT_FOUND" => Some(MULTIPART_BOUNDARY_NOT_FOUND),
            "MULTIPART_MALFORMED_PART_HEADER" => Some(MULTIPART_MALFORMED_PART_HEADER),
            "MULTIPART_UNEXPECTED_END_OF_FORM" => Some(MULTIPART_UNEXPECTED_END_OF_FORM),
            "MULTIPART_UNEXPECTED_END_OF_FILE" => Some(MULTIPART_UNEXPECTED_END_OF_FILE),
            "UNSUPPORTED_CONTENT_TYPE" => Some(UNSUPPORTED_CONTENT_TYPE),
            _ => None,
        }
    }
}
