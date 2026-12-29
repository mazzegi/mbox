package esv2

type MetaData map[string]any

func (m MetaData) Add(typ string, value any) {
	m[typ] = value
}

func (md MetaData) User() string {
	if u, ok := md["user"]; ok {
		if u, ok := u.(string); ok {
			return u
		}
	}
	return ""
}

func UserMeta(user string) MetaData {
	return MetaData{
		"user": user,
	}
}
