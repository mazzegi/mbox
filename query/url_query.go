package query

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/pkg/errors"
)

func parseConditionComparator(c string) (Comparator, error) {
	switch Comparator(c) {
	case ComparatorEqual:
		return ComparatorEqual, nil
	case ComparatorNotEqual:
		return ComparatorNotEqual, nil
	case ComparatorLess:
		return ComparatorLess, nil
	case ComparatorGreater:
		return ComparatorGreater, nil
	case ComparatorLike:
		return ComparatorLike, nil
	case ComparatorLessEqual:
		return ComparatorLessEqual, nil
	case ComparatorGreaterEqual:
		return ComparatorGreaterEqual, nil
	case ComparatorIn:
		return ComparatorIn, nil
	case ComparatorNotIn:
		return ComparatorNotIn, nil
	default:
		return "", errors.Errorf("invalid comparator")
	}
}

func parseCondition(s string) (Condition, error) {
	sl := strings.SplitN(s, ",", 3)
	if len(sl) != 3 {
		return Condition{}, fmt.Errorf("invalid condition format %q", s)
	}
	c, err := parseConditionComparator(sl[1])
	if err != nil {
		return Condition{}, fmt.Errorf("parse comparator %q: %w", sl[1], err)
	}
	return Condition{
		Name:  sl[0],
		Comp:  c,
		Value: sl[2],
	}, nil
}

// parseSort expect values like this: "foo,asc"
func parseSort(s string) (Sort, error) {
	sl := strings.Split(s, ",")
	if len(sl) != 2 {
		return Sort{}, fmt.Errorf("invalid sort format %q", s)
	}
	switch strings.ToUpper(sl[1]) {
	case string(SortASC):
		return Sort{Name: sl[0], Order: SortASC}, nil

	case string(SortDESC):
		return Sort{Name: sl[0], Order: SortDESC}, nil

	default:
		return Sort{}, fmt.Errorf("invalid sort orde %q", strings.ToUpper(sl[1]))
	}
}

func FromURLValues(uvs url.Values) (Query, error) {
	q := Query{
		Params: make(map[string]string),
	}
	for key, values := range uvs {
		if len(values) == 0 {
			// better safe than sorry
			continue
		}
		val := strings.TrimSpace(values[0])

		var err error
		switch key {
		case "limit":
			if q.LimitOffset.Limit, err = strconv.Atoi(val); err != nil {
				return Query{}, fmt.Errorf("limit: atoi %q: %w", val, err)
			}
		case "offset":
			if q.LimitOffset.Offset, err = strconv.Atoi(val); err != nil {
				return Query{}, fmt.Errorf("offset: atoi %q: %w", val, err)
			}
		case "condition":
			for _, s := range values {
				c, err := parseCondition(s)
				if err != nil {
					return Query{}, fmt.Errorf("parse_condition %q: %w", s, err)
				}
				q.Conditions = append(q.Conditions, c)
			}
		case "sort":
			for _, v := range values {
				s, err := parseSort(v)
				if err != nil {
					return Query{}, fmt.Errorf("parse_sort %q: %w", v, err)
				}
				q.Sorts = append(q.Sorts, s)
			}
		case "search":
			q.Search = Search{Value: strings.Join(values, " ")}
		default:
			q.Params[key] = val
		}
	}
	return q, nil
}
