package apperr

import "encoding/json"

type Error struct {
	httpStatus int
	code       string
	message    string
	typ        string
	param      string
}

func New(httpStatus int, typ, code, message, param string) *Error {
	return &Error{
		httpStatus: httpStatus,
		typ:        typ,
		code:       code,
		message:    message,
		param:      param,
	}
}

func (e *Error) HTTPStatus() int { return e.httpStatus }
func (e *Error) Error() string   { return e.message }

type errorBody struct {
	Code    string  `json:"code"`
	Message string  `json:"message"`
	Type    string  `json:"type"`
	Param   *string `json:"param"`
}

type errorEnvelope struct {
	Error errorBody `json:"error"`
}

func (e *Error) MarshalJSON() ([]byte, error) {
	var p *string
	if e.param != "" {
		p = &e.param
	}
	return json.Marshal(errorEnvelope{
		Error: errorBody{
			Code:    e.code,
			Message: e.message,
			Type:    e.typ,
			Param:   p,
		},
	})
}
